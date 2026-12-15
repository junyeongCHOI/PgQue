-- A pack shares one lane and expiry. ACK the returned range only after processing it.
-- After a crash, replay begins at the first unacknowledged offset.
BEGIN;

CREATE TABLE aq.pack_state (
    lane_id bigint NOT NULL REFERENCES aq.lane,
    pack_id bigint GENERATED ALWAYS AS IDENTITY (CACHE 256),
    item_count integer NOT NULL CHECK (item_count BETWEEN 1 AND 1000),
    acked_through integer NOT NULL DEFAULT 0,
    issued_through integer NOT NULL DEFAULT 0,
    generation bigint NOT NULL DEFAULT 0,
    visible_at timestamptz NOT NULL,
    lease_until timestamptz,
    expires_at timestamptz,
    PRIMARY KEY (lane_id, pack_id),
    CHECK (0 <= acked_through AND acked_through <= issued_through AND issued_through <= item_count)
);

-- Lease and ACK updates never rewrite the immutable payload array.
CREATE TABLE aq.pack_data (
    lane_id bigint NOT NULL,
    pack_id bigint NOT NULL,
    payloads text[] NOT NULL,
    PRIMARY KEY (lane_id, pack_id),
    FOREIGN KEY (lane_id, pack_id) REFERENCES aq.pack_state ON DELETE CASCADE
);
ALTER TABLE aq.pack_state ADD COLUMN IF NOT EXISTS hibernated boolean NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS pack_state_sleeping ON aq.pack_state(lane_id) WHERE hibernated;
CREATE INDEX pack_due ON aq.pack_state(lane_id, visible_at, pack_id) WHERE NOT hibernated;
CREATE INDEX pack_expiry ON aq.pack_state(lane_id, expires_at) WHERE expires_at IS NOT NULL;

CREATE OR REPLACE FUNCTION aq.enqueue_pack(p_lane bigint, p_payloads text[], p_ttl interval DEFAULT NULL)
RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    cold boolean := aq._publish_cold(p_lane);
    new_id bigint;
    expires timestamptz := aq._deadline(statement_timestamp(), p_ttl);
BEGIN
    IF p_payloads IS NULL OR cardinality(p_payloads) NOT BETWEEN 1 AND 1000
        OR array_ndims(p_payloads) <> 1 OR array_lower(p_payloads, 1) <> 1 THEN
        RAISE EXCEPTION 'supply a one-dimensional, 1-based pack of 1..1000 items'
            USING ERRCODE = '22023';
    END IF;
    IF array_position(p_payloads, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'pack payloads cannot contain nulls' USING ERRCODE = '22023';
    END IF;
    INSERT INTO aq.pack_state(hibernated,lane_id,item_count,visible_at,expires_at)
    VALUES (cold,p_lane,cardinality(p_payloads),statement_timestamp(),expires) RETURNING pack_id INTO new_id;
    INSERT INTO aq.pack_data(lane_id,pack_id,payloads) VALUES (p_lane,new_id,p_payloads);
    RETURN new_id;
END
$$;

CREATE OR REPLACE FUNCTION aq.claim_pack(p_lane bigint, p_limit integer DEFAULT 1000,
                              p_lease interval DEFAULT interval '30 seconds')
RETURNS TABLE(pack_id bigint, generation bigint, first_offset integer, last_offset integer,
              payloads text[], expires_at timestamptz, lease_until timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    cutoff timestamptz := clock_timestamp();
    lease_end timestamptz;
    keys text[];
    chosen aq.pack_state%ROWTYPE;
    wanted integer;
    allowed integer;
    next_time timestamptz;
    end_offset integer;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000 OR p_lease IS NULL THEN
        RAISE EXCEPTION 'claim_pack needs a limit of 1..1000 and a finite positive lease'
            USING ERRCODE = '22023';
    END IF;
    PERFORM aq._deadline(cutoff,p_lease);
    SELECT l.quota_keys INTO STRICT keys FROM aq.lane AS l WHERE l.lane_id = p_lane FOR KEY SHARE OF l;
    SELECT s.* INTO chosen FROM aq.pack_state AS s
    WHERE NOT s.hibernated AND s.lane_id = p_lane AND s.visible_at <= cutoff
      AND (s.expires_at IS NULL OR s.expires_at > cutoff)
    ORDER BY s.visible_at, s.pack_id LIMIT 1 FOR UPDATE SKIP LOCKED;
    IF NOT FOUND THEN RETURN; END IF;
    -- After a lost lease, restart at the durable checkpoint. A smaller current
    -- limit/quota may divide the replay into multiple ranges.
    wanted := least(p_limit,
        CASE WHEN chosen.issued_through > chosen.acked_through
             THEN chosen.issued_through ELSE chosen.item_count END - chosen.acked_through);

    IF cardinality(keys) > 0 THEN
        PERFORM aq.lock_quota_keys(keys);
    END IF;
    cutoff := clock_timestamp();
    IF chosen.expires_at IS NOT NULL AND chosen.expires_at <= cutoff THEN RETURN; END IF;
    IF cardinality(keys) > 0 THEN
        SELECT q.granted, q.retry_at INTO STRICT allowed,next_time FROM aq._take_locked_quota(keys,wanted) AS q;
        IF allowed = 0 THEN
            UPDATE aq.pack_state AS s SET visible_at = next_time
            WHERE s.lane_id = p_lane AND s.pack_id = chosen.pack_id AND NOT (SELECT aq._has_groups(p_lane));
            RETURN;
        END IF;
    ELSE
        allowed := wanted;
    END IF;

    lease_end := aq._deadline(cutoff,p_lease);
    end_offset := chosen.acked_through + allowed;
    UPDATE aq.pack_state AS s
    SET visible_at = lease_end, lease_until = lease_end,
        issued_through = end_offset, generation = chosen.generation + 1
    WHERE s.lane_id = p_lane AND s.pack_id = chosen.pack_id;

    RETURN QUERY
    SELECT chosen.pack_id, chosen.generation + 1, chosen.acked_through + 1, end_offset,
        CASE WHEN chosen.acked_through = 0 AND end_offset = chosen.item_count THEN d.payloads
             ELSE d.payloads[chosen.acked_through+1:end_offset] END,
        chosen.expires_at, lease_end
    FROM aq.pack_data AS d WHERE d.lane_id = p_lane AND d.pack_id = chosen.pack_id;
END
$$;

CREATE FUNCTION aq.ack_pack(p_lane bigint, p_pack_id bigint, p_generation bigint)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    chosen aq.pack_state%ROWTYPE;
BEGIN
    SELECT s.* INTO chosen FROM aq.pack_state AS s
    WHERE s.lane_id = p_lane AND s.pack_id = p_pack_id AND s.generation = p_generation
      AND s.issued_through > s.acked_through FOR UPDATE;
    IF NOT FOUND THEN RETURN false; END IF;
    IF chosen.issued_through = chosen.item_count THEN
        DELETE FROM aq.pack_state AS s WHERE s.lane_id = p_lane AND s.pack_id = p_pack_id;
    ELSE
        UPDATE aq.pack_state AS s
        SET acked_through = chosen.issued_through, visible_at = clock_timestamp(), lease_until = NULL
        WHERE s.lane_id = p_lane AND s.pack_id = p_pack_id;
    END IF;
    RETURN true;
END
$$;

CREATE FUNCTION aq.prune_expired_packs(p_lane bigint, p_limit integer DEFAULT 1000)
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    cutoff timestamptz := clock_timestamp();
    pruned integer;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'prune limit must be 1..10000' USING ERRCODE = '22023';
    END IF;
    WITH picked AS (
        SELECT s.pack_id FROM aq.pack_state AS s
        WHERE s.lane_id = p_lane AND s.expires_at <= cutoff
          AND (s.lease_until IS NULL OR s.lease_until <= cutoff)
        ORDER BY s.expires_at LIMIT p_limit FOR UPDATE SKIP LOCKED
    )
    DELETE FROM aq.pack_state AS s USING picked AS p WHERE s.lane_id = p_lane AND s.pack_id = p.pack_id;
    GET DIAGNOSTICS pruned = ROW_COUNT;
    RETURN pruned;
END
$$;

REVOKE ALL ON FUNCTION aq.enqueue_pack(bigint,text[],interval),
    aq.claim_pack(bigint,integer,interval), aq.ack_pack(bigint,bigint,bigint),
    aq.prune_expired_packs(bigint,integer) FROM PUBLIC;
COMMIT;
