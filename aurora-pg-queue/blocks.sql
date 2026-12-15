-- At-most-once blocks. The producer fixes (block_id, zero-based offset) before
-- the first send. Never change the membership of an already submitted block.
BEGIN;

CREATE TABLE IF NOT EXISTS aq.once_block (
    block_id uuid PRIMARY KEY,
    lane_id bigint NOT NULL REFERENCES aq.lane,
    item_count integer NOT NULL CHECK (item_count BETWEEN 1 AND 1000),
    buffered boolean NOT NULL DEFAULT false,
    payload_hash bytea,
    CHECK ((payload_hash IS NULL) = buffered),
    created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    expires_at timestamptz,
    next_offset integer NOT NULL DEFAULT 0,
    ack_count integer NOT NULL DEFAULT 0,
    CHECK (0 <= ack_count AND ack_count <= next_offset AND next_offset <= item_count)
);

ALTER TABLE aq.once_block ADD COLUMN IF NOT EXISTS hourly boolean NOT NULL DEFAULT false,
                          ADD COLUMN IF NOT EXISTS trimmed boolean NOT NULL DEFAULT false,
                          ADD COLUMN IF NOT EXISTS scheduled_at timestamptz,
                          ADD COLUMN IF NOT EXISTS schedule_shard smallint,
                          ADD COLUMN IF NOT EXISTS schedule_expired boolean NOT NULL DEFAULT false;
-- Keep the immediate poll independent of the number of future reservations.
-- Name the new index separately so upgrades cannot silently keep the old predicate.
ALTER TABLE aq.once_block ADD COLUMN IF NOT EXISTS hibernated boolean NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS once_block_sleeping ON aq.once_block(lane_id) WHERE hibernated;
CREATE INDEX IF NOT EXISTS block_immediate ON aq.once_block
    (lane_id,buffered,coalesce(expires_at,'infinity'::timestamptz),created_at,block_id)
    WHERE scheduled_at IS NULL AND next_offset < item_count AND NOT hibernated;
DROP INDEX IF EXISTS aq.block_ready;
CREATE INDEX IF NOT EXISTS block_immediate_inline_due ON aq.once_block(expires_at)
    WHERE scheduled_at IS NULL AND NOT hourly AND NOT trimmed AND next_offset < item_count AND expires_at IS NOT NULL;
DROP INDEX IF EXISTS aq.block_inline_due;
CREATE INDEX IF NOT EXISTS block_preserve ON aq.once_block(expires_at)
    WHERE hourly AND ack_count < next_offset;
CREATE INDEX IF NOT EXISTS block_immediate_expiry ON aq.once_block (expires_at)
    WHERE scheduled_at IS NULL AND next_offset < item_count AND expires_at IS NOT NULL;
DROP INDEX IF EXISTS aq.block_expiry;

-- Keep the array immutable and out of the small, frequently updated state row.
CREATE TABLE IF NOT EXISTS aq.block_body (
    block_id uuid PRIMARY KEY REFERENCES aq.once_block,
    bodies bytea[] NOT NULL
);
ALTER TABLE aq.block_body ALTER COLUMN bodies SET STORAGE EXTERNAL;

CREATE TABLE IF NOT EXISTS aq.block_issue (
    block_id uuid NOT NULL REFERENCES aq.once_block,
    first_offset integer NOT NULL CHECK (first_offset >= 0),
    item_count integer NOT NULL CHECK (item_count BETWEEN 1 AND 1000),
    receipt uuid NOT NULL,
    issued_at timestamptz NOT NULL,
    ack_due_at timestamptz NOT NULL,
    acked bit varying NOT NULL,
    failures integer NOT NULL DEFAULT 0,
    closed boolean NOT NULL DEFAULT false,
    PRIMARY KEY (block_id, first_offset),
    CHECK (bit_length(acked) = item_count),
    CHECK (failures BETWEEN 0 AND item_count)
) WITH (fillfactor = 75);
CREATE INDEX IF NOT EXISTS block_waiting ON aq.block_issue (ack_due_at) WHERE NOT closed;

CREATE TABLE IF NOT EXISTS aq.block_error (
    block_id uuid NOT NULL,
    first_offset integer NOT NULL,
    item_offset integer NOT NULL,
    error_text text NOT NULL,
    failed_at timestamptz NOT NULL,
    PRIMARY KEY (block_id, item_offset),
    FOREIGN KEY (block_id, first_offset) REFERENCES aq.block_issue
);

CREATE OR REPLACE FUNCTION aq.enqueue_block(
    p_lane bigint, p_block_id uuid, p_bodies bytea[], p_ttl interval DEFAULT NULL
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    expiry timestamptz := aq._deadline(statement_timestamp(), p_ttl);
    flags integer := aq._publish_flags(p_lane,expiry);
    timed boolean := (flags & 1)=1;
    cold boolean := (flags & 2)=2;
    fingerprint bytea;
BEGIN
    IF p_lane IS NULL OR p_block_id IS NULL OR p_bodies IS NULL
       OR cardinality(p_bodies) NOT BETWEEN 1 AND 1000
       OR array_ndims(p_bodies) <> 1 OR array_lower(p_bodies, 1) <> 1 THEN
        RAISE EXCEPTION 'expected lane, block ID and 1..1000 binary payloads' USING ERRCODE = '22023';
    END IF;
    IF array_position(p_bodies, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'null block payload' USING ERRCODE = '22023';
    END IF;
    -- array_send includes element lengths, so splitting identical bytes at
    -- different boundaries cannot masquerade as a retry.
    fingerprint := sha256(array_send(p_bodies));
    INSERT INTO aq.once_block(hibernated,block_id, lane_id, item_count, payload_hash, expires_at,hourly)
    VALUES (cold,p_block_id,p_lane,cardinality(p_bodies),fingerprint,expiry,timed)
    ON CONFLICT (block_id) DO NOTHING;
    IF FOUND THEN
        IF timed THEN
            INSERT INTO aq.ttl_payload(expires_at,id,is_block,bodies) VALUES (expiry,p_block_id,true,p_bodies);
        ELSE
            INSERT INTO aq.block_body VALUES (p_block_id,p_bodies);
        END IF;
        RETURN true;
    END IF;
    IF NOT EXISTS (SELECT FROM aq.once_block AS b WHERE b.block_id = p_block_id AND b.scheduled_at IS NULL
                   AND b.lane_id = p_lane AND b.payload_hash = fingerprint) THEN
        RAISE EXCEPTION 'block ID reused with different lane, order or contents' USING ERRCODE = '22023';
    END IF;
    RETURN false;
END
$$;

-- Buffered single submissions: the UUID ledger is independent of flush timing.
-- Its unique key survives a complete ACK and any later regrouping on retry.
CREATE TABLE IF NOT EXISTS aq.buffered_event (
    event_id uuid PRIMARY KEY,
    lane_id bigint NOT NULL,
    payload_hash bytea NOT NULL,
    block_id uuid NOT NULL,
    request_pos integer NOT NULL
);

ALTER TABLE aq.buffered_event ADD COLUMN IF NOT EXISTS scheduled_at timestamptz;

CREATE OR REPLACE FUNCTION aq.enqueue_buffered(
    p_lane bigint, p_ids uuid[], p_bodies bytea[], p_ttl interval DEFAULT NULL
) RETURNS integer[] LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    batch_id uuid := gen_random_uuid();
    positions integer[];
    fresh bytea[];
    expires timestamptz := aq._deadline(statement_timestamp(), p_ttl);
    flags integer := aq._publish_flags(p_lane,expires);
    timed boolean := (flags & 1)=1;
    cold boolean := (flags & 2)=2;
BEGIN
    IF p_lane IS NULL OR p_ids IS NULL OR p_bodies IS NULL
       OR cardinality(p_ids) NOT BETWEEN 1 AND 1000 OR cardinality(p_ids) <> cardinality(p_bodies)
       OR array_ndims(p_ids) <> 1 OR array_ndims(p_bodies) <> 1
       OR array_lower(p_ids,1) <> 1 OR array_lower(p_bodies,1) <> 1 THEN
        RAISE EXCEPTION 'expected lane and 1..1000 paired UUIDs and messages' USING ERRCODE = '22023';
    END IF;
    IF array_position(p_ids,NULL) IS NOT NULL OR array_position(p_bodies,NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'null item' USING ERRCODE = '22023';
    END IF;
    -- A conflict must not force a second write of the preceding rows.
    WITH added AS (
        INSERT INTO aq.buffered_event(event_id, lane_id, payload_hash, block_id, request_pos)
        SELECT i.id, p_lane, sha256(i.body), batch_id, i.ord
        FROM unnest(p_ids,p_bodies) WITH ORDINALITY AS i(id,body,ord)
        ORDER BY i.id,i.ord
        ON CONFLICT (event_id) DO NOTHING
        RETURNING event_id,request_pos
    )
    SELECT coalesce(array_agg(request_pos ORDER BY request_pos), ARRAY[]::integer[])
    INTO positions FROM added;

    IF cardinality(positions) < cardinality(p_ids) AND EXISTS (
        SELECT FROM unnest(p_ids,p_bodies) AS i(id,body)
        LEFT JOIN LATERAL (
            SELECT x.lane_id,x.payload_hash,x.scheduled_at FROM aq.buffered_event x WHERE x.event_id=i.id LIMIT 1
        ) AS e ON true
        WHERE e.scheduled_at IS NOT NULL OR e.lane_id IS DISTINCT FROM p_lane OR e.payload_hash IS DISTINCT FROM sha256(i.body)
    ) THEN
        RAISE EXCEPTION 'event UUID reused with a different lane or payload' USING ERRCODE = '22023';
    END IF;
    IF cardinality(positions) > 0 THEN
        IF cardinality(positions) = cardinality(p_ids) THEN
            fresh := ARRAY(SELECT uuid_send(v.id) || v.body FROM unnest(p_ids,p_bodies) AS v(id,body));
        ELSE
            fresh := ARRAY(SELECT uuid_send(v.id) || v.body
                           FROM unnest(p_ids,p_bodies) WITH ORDINALITY AS v(id,body,ord)
                           JOIN unnest(positions) p(pos) ON p.pos=v.ord ORDER BY v.ord);
        END IF;
        INSERT INTO aq.once_block(hibernated,block_id,lane_id,item_count,buffered,payload_hash,expires_at,hourly)
        VALUES (cold,batch_id,p_lane,cardinality(fresh),true,NULL,expires,timed);
        IF timed THEN
            INSERT INTO aq.ttl_payload(expires_at,id,is_block,bodies) VALUES (expires,batch_id,true,fresh);
        ELSE
            INSERT INTO aq.block_body VALUES (batch_id,fresh);
        END IF;
    END IF;
    RETURN positions;
END
$$;


CREATE OR REPLACE FUNCTION aq._consume_block(
    p_lane bigint, p_limit integer, p_timeout interval, p_buffered boolean
) RETURNS TABLE(block_id uuid, first_offset integer, receipt uuid, item_count integer,
                data bytea, expires_at timestamptz, ack_due_at timestamptz)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    b aq.once_block%ROWTYPE;
    at_time timestamptz := clock_timestamp();
    keys text[];
    wanted integer;
    end_offset integer;
BEGIN
    IF p_lane IS NULL OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000 OR p_timeout IS NULL THEN
        RAISE EXCEPTION 'expected lane, limit of 1..1000 and timeout' USING ERRCODE = '22023';
    END IF;
    PERFORM aq._deadline(at_time, p_timeout);
    SELECT s.* INTO b FROM aq.once_block AS s
    WHERE NOT s.hibernated AND s.scheduled_at IS NULL AND s.lane_id = p_lane AND s.buffered = p_buffered AND s.next_offset < s.item_count
      AND coalesce(s.expires_at, 'infinity'::timestamptz) > at_time
    ORDER BY coalesce(s.expires_at, 'infinity'::timestamptz), s.created_at, s.block_id
    LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
    IF NOT FOUND THEN RETURN; END IF;

    SELECT l.quota_keys INTO STRICT keys FROM aq.lane AS l WHERE l.lane_id = p_lane FOR KEY SHARE OF l;
    IF cardinality(keys) > 0 THEN PERFORM aq.lock_quota_keys(keys); END IF;
    at_time := clock_timestamp();
    IF b.expires_at <= at_time THEN RETURN; END IF;
    wanted := least(p_limit, b.item_count - b.next_offset);
    SELECT q.granted INTO STRICT item_count FROM aq._take_locked_quota_at(keys, wanted, at_time) AS q;
    IF item_count = 0 THEN RETURN; END IF;

    block_id := b.block_id;
    first_offset := b.next_offset;
    receipt := gen_random_uuid();
    expires_at := b.expires_at;
    ack_due_at := aq._deadline(at_time, p_timeout);
    end_offset := first_offset + item_count;
    UPDATE aq.once_block AS s SET next_offset = end_offset
    WHERE s.block_id = b.block_id;
    INSERT INTO aq.block_issue(block_id, first_offset, item_count, receipt, issued_at, ack_due_at, acked)
    VALUES (block_id, first_offset, item_count, receipt, at_time, ack_due_at, repeat('0', item_count)::varbit);
    IF b.hourly THEN
        SELECT array_send(CASE WHEN item_count = b.item_count THEN d.bodies
                               ELSE d.bodies[first_offset+1:first_offset+item_count] END)
        INTO STRICT data FROM aq.ttl_payload AS d
        WHERE d.expires_at=b.expires_at AND d.id=b.block_id AND d.is_block;
    ELSE
        SELECT array_send(CASE WHEN item_count = b.item_count THEN d.bodies
                               ELSE d.bodies[first_offset+1:first_offset+item_count] END)
        INTO STRICT data FROM aq.block_body AS d WHERE d.block_id = b.block_id;
    END IF;
    RETURN NEXT;
END
$$;

CREATE OR REPLACE FUNCTION aq.consume_block(
    p_lane bigint, p_limit integer DEFAULT 1000, p_timeout interval DEFAULT interval '15 minutes'
) RETURNS TABLE(block_id uuid, first_offset integer, receipt uuid, item_count integer,
                data bytea, expires_at timestamptz, ack_due_at timestamptz)
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT * FROM aq._consume_block(p_lane, p_limit, p_timeout, false)
$$;

CREATE OR REPLACE FUNCTION aq.consume_buffered(
    p_lane bigint, p_limit integer DEFAULT 1000, p_timeout interval DEFAULT interval '15 minutes'
) RETURNS TABLE(block_id uuid, first_offset integer, receipt uuid, item_count integer,
                data bytea, expires_at timestamptz, ack_due_at timestamptz)
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT * FROM aq._consume_block(p_lane, p_limit, p_timeout, true)
$$;

-- Serialize all terminal actions for a range on its one issue row.
-- NULL offset = whole-range success. Explicit failures can never be ACKed.
CREATE OR REPLACE FUNCTION aq._finish_block(
    p_id uuid, p_start integer, p_receipt uuid, p_offset integer, p_error text
) RETURNS boolean LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    issued aq.block_issue%ROWTYPE;
    relative_offset integer;
    added integer;
    complete boolean;
BEGIN
    SELECT i.* INTO issued FROM aq.block_issue AS i
    WHERE i.block_id = p_id AND i.first_offset = p_start AND i.receipt = p_receipt
    FOR NO KEY UPDATE;
    IF NOT FOUND THEN RETURN false; END IF;

    IF p_offset IS NULL THEN
        IF issued.failures <> 0 THEN RETURN false; END IF;
        IF issued.closed THEN RETURN true; END IF;
        added := issued.item_count - bit_count(issued.acked);
        issued.acked := repeat('1', issued.item_count)::varbit;
    ELSE
        IF p_offset < p_start OR p_offset >= p_start + issued.item_count THEN RETURN false; END IF;
        relative_offset := p_offset - p_start;
        IF get_bit(issued.acked, relative_offset) = 1 THEN RETURN p_error IS NULL; END IF;
        IF issued.failures > 0 AND EXISTS (
            SELECT FROM aq.block_error AS e WHERE e.block_id = p_id AND e.item_offset = p_offset
        ) THEN
            RETURN EXISTS (SELECT FROM aq.block_error AS e WHERE e.block_id = p_id
                           AND e.item_offset = p_offset AND e.error_text = p_error);
        END IF;
        IF p_error IS NOT NULL THEN
            INSERT INTO aq.block_error VALUES (p_id, p_start, p_offset, p_error, clock_timestamp());
            issued.failures := issued.failures + 1;
            added := 0;
        ELSE
            issued.acked := set_bit(issued.acked, relative_offset, 1);
            added := 1;
        END IF;
    END IF;

    UPDATE aq.block_issue SET acked = issued.acked, failures = issued.failures,
        closed = (bit_count(issued.acked) + issued.failures = issued.item_count)
    WHERE block_id = p_id AND first_offset = p_start;
    IF added > 0 THEN
        UPDATE aq.once_block SET ack_count = ack_count + added WHERE block_id = p_id
        RETURNING NOT hourly AND (scheduled_at IS NULL OR trimmed) AND ack_count = next_offset AND (trimmed OR next_offset = item_count) INTO STRICT complete;
        IF complete THEN DELETE FROM aq.block_body WHERE block_id = p_id; END IF;
    END IF;
    RETURN true;
END
$$;

CREATE OR REPLACE FUNCTION aq.ack_block(p_id uuid, p_start integer, p_receipt uuid)
RETURNS boolean LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT aq._finish_block(p_id, p_start, p_receipt, NULL, NULL)
$$;
CREATE OR REPLACE FUNCTION aq.ack_item(p_id uuid, p_start integer, p_receipt uuid, p_offset integer)
RETURNS boolean LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT CASE WHEN p_offset IS NULL THEN false
                ELSE aq._finish_block(p_id, p_start, p_receipt, p_offset, NULL) END
$$;
CREATE OR REPLACE FUNCTION aq.fail_item(p_id uuid, p_start integer, p_receipt uuid, p_offset integer, p_error text)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF p_offset IS NULL OR p_error IS NULL OR btrim(p_error) = '' THEN
        RAISE EXCEPTION 'failure needs item offset and error description' USING ERRCODE = '22023';
    END IF;
    RETURN aq._finish_block(p_id, p_start, p_receipt, p_offset, p_error);
END
$$;

-- Expand only unresolved offsets for operator queries. An elapsed timer never
-- changes the dispatch cursor. Failure, expiry and timeout are disjoint.
CREATE OR REPLACE VIEW aq.block_dlq AS
SELECT contents.lane_id, contents.block_id, contents.item_offset, reason, dead_at, error_text,
       CASE WHEN contents.buffered THEN substring(contents.body FROM 17) ELSE contents.body END AS payload,
       CASE WHEN contents.buffered THEN encode(substring(contents.body FROM 1 FOR 16),'hex')::uuid END AS event_id
FROM (
    SELECT b.lane_id, i.block_id, (n.ord-1)::integer AS item_offset, 'ack_timeout'::text AS reason,
           i.ack_due_at AS dead_at, NULL::text AS error_text, n.body AS body, b.buffered
    FROM aq.block_issue AS i
    JOIN aq.once_block AS b USING (block_id)
    JOIN LATERAL (
        SELECT storage.bodies FROM aq.block_body storage WHERE NOT b.hourly AND storage.block_id=b.block_id
        UNION ALL
        SELECT storage.bodies FROM aq.ttl_payload storage
        WHERE b.hourly AND storage.id=b.block_id AND storage.expires_at=b.expires_at AND storage.is_block
        UNION ALL
        SELECT storage.bodies FROM aq.schedule_payload storage
        WHERE b.scheduled_at IS NOT NULL AND NOT b.trimmed
          AND storage.scheduled_at=b.scheduled_at AND storage.block_id=b.block_id
    ) d ON true
    CROSS JOIN LATERAL unnest(d.bodies) WITH ORDINALITY AS n(body,ord)
    WHERE NOT i.closed AND i.ack_due_at <= statement_timestamp()
      AND CASE WHEN n.ord > i.first_offset AND n.ord <= i.first_offset+i.item_count
               THEN get_bit(i.acked,(n.ord-1)::integer-i.first_offset)=0 ELSE false END
      AND NOT EXISTS (SELECT FROM aq.block_error AS e WHERE e.block_id=i.block_id AND e.item_offset=(n.ord-1)::integer)
    UNION ALL
    SELECT b.lane_id, e.block_id, e.item_offset, 'failed', e.failed_at, e.error_text, d.bodies[e.item_offset+1], b.buffered
    FROM aq.block_error AS e JOIN aq.once_block AS b USING (block_id) JOIN LATERAL (
        SELECT storage.bodies FROM aq.block_body storage WHERE NOT b.hourly AND storage.block_id=b.block_id
        UNION ALL
        SELECT storage.bodies FROM aq.ttl_payload storage
        WHERE b.hourly AND storage.id=b.block_id AND storage.expires_at=b.expires_at AND storage.is_block
        UNION ALL
        SELECT storage.bodies FROM aq.schedule_payload storage
        WHERE b.scheduled_at IS NOT NULL AND NOT b.trimmed
          AND storage.scheduled_at=b.scheduled_at AND storage.block_id=b.block_id
    ) d ON true
    UNION ALL
    SELECT b.lane_id,b.block_id,(n.ord-1)::integer,'expired',b.expires_at,NULL,n.body,b.buffered
    FROM aq.once_block b JOIN aq.block_body d USING(block_id)
    CROSS JOIN LATERAL unnest(d.bodies) WITH ORDINALITY n(body,ord)
    WHERE b.scheduled_at IS NULL AND NOT b.hourly AND NOT b.trimmed AND b.next_offset<b.item_count
      AND b.expires_at<=statement_timestamp() AND n.ord>b.next_offset
    UNION ALL
    SELECT b.lane_id,b.block_id,(n.ord-1)::integer,'expired',b.expires_at,NULL,n.body,b.buffered
    FROM aq.once_block b JOIN aq.ttl_payload d ON d.expires_at=b.expires_at AND d.id=b.block_id AND d.is_block
    CROSS JOIN LATERAL unnest(d.bodies) WITH ORDINALITY n(body,ord)
    WHERE b.scheduled_at IS NULL AND b.hourly AND b.next_offset<b.item_count AND n.ord>b.next_offset
      AND b.expires_at<=statement_timestamp()
      AND b.expires_at >= (SELECT min(h.starts_at) FROM aq.ttl_hour h)
    UNION ALL
    SELECT b.lane_id,b.block_id,(n.ord-1)::integer,'expired',b.expires_at,NULL,n.body,b.buffered
    FROM aq.once_block b JOIN aq.schedule_payload d
      ON d.scheduled_at=b.scheduled_at AND d.block_id=b.block_id
    CROSS JOIN LATERAL unnest(d.bodies) WITH ORDINALITY n(body,ord)
    WHERE b.scheduled_at IS NOT NULL AND NOT b.trimmed AND b.next_offset<b.item_count
      AND n.ord>b.next_offset AND b.expires_at<=statement_timestamp()
) AS contents;

REVOKE ALL ON TABLE aq.once_block, aq.block_body, aq.block_issue, aq.block_error, aq.buffered_event, aq.block_dlq FROM PUBLIC;
REVOKE ALL ON FUNCTION aq.enqueue_block(bigint,uuid,bytea[],interval),
    aq.consume_block(bigint,integer,interval), aq._consume_block(bigint,integer,interval,boolean),
    aq.enqueue_buffered(bigint,uuid[],bytea[],interval), aq.consume_buffered(bigint,integer,interval),
    aq._finish_block(uuid,integer,uuid,integer,text),
    aq.ack_block(uuid,integer,uuid), aq.ack_item(uuid,integer,uuid,integer),
    aq.fail_item(uuid,integer,uuid,integer,text) FROM PUBLIC;
COMMIT;
