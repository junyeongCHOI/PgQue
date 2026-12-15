-- Install after once.sql. Each event retains its own identity, receipt and deadline.
BEGIN;

CREATE OR REPLACE FUNCTION aq.enqueue_once_mask(
    p_lane bigint, p_event_ids uuid[], p_payloads text[], p_ttl interval DEFAULT NULL
) RETURNS boolean[] LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    expires timestamptz := aq._deadline(statement_timestamp(), p_ttl);
    flags integer := aq._publish_flags(p_lane,expires);
    timed boolean := (flags & 1)=1;
    cold boolean := (flags & 2)=2;
    added uuid[];
    inserted integer;
BEGIN
    IF p_lane IS NULL OR p_event_ids IS NULL OR p_payloads IS NULL
       OR cardinality(p_event_ids) NOT BETWEEN 1 AND 10000
       OR cardinality(p_payloads) <> cardinality(p_event_ids)
       OR array_ndims(p_event_ids) <> 1 OR array_ndims(p_payloads) <> 1 THEN
        RAISE EXCEPTION 'provide a lane and 1..10000 paired event IDs and payloads'
            USING ERRCODE = '22023';
    END IF;
    IF array_position(p_event_ids, NULL) IS NOT NULL OR array_position(p_payloads, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'event IDs and payloads cannot be null' USING ERRCODE = '22023';
    END IF;

    WITH fresh AS (
        INSERT INTO aq.once_job(hibernated,event_id,lane_id,payload,payload_hash,expires_at,hourly)
        SELECT cold,i.id,p_lane,CASE WHEN NOT timed THEN i.body END,sha256(convert_to(i.body,'UTF8')),expires,timed
        FROM unnest(p_event_ids,p_payloads) WITH ORDINALITY i(id,body,ord)
        ORDER BY i.id,i.ord ON CONFLICT(event_id) DO NOTHING RETURNING event_id
    )
    SELECT coalesce(array_agg(event_id),'{}') INTO added FROM fresh;
    inserted:=cardinality(added);

    -- A second command sees a concurrent winner in READ COMMITTED. Check both
    -- previous events and repeated IDs in this request, even after ACK cleared
    -- the payload. A mismatched pair rolls back the entire insert.
    IF inserted < cardinality(p_event_ids) AND EXISTS (
        SELECT FROM unnest(p_event_ids, p_payloads) AS i(id, body)
        LEFT JOIN LATERAL (
            SELECT existing.lane_id, existing.payload_hash FROM aq.once_job AS existing
            WHERE existing.event_id = i.id LIMIT 1
        ) AS j ON true
        WHERE j.lane_id IS DISTINCT FROM p_lane
           OR j.payload_hash IS DISTINCT FROM sha256(convert_to(i.body, 'UTF8'))
    ) THEN
        RAISE EXCEPTION 'event ID reused with a different lane or payload' USING ERRCODE = '22023';
    END IF;
    IF inserted=cardinality(p_event_ids) THEN
        IF timed THEN
            INSERT INTO aq.ttl_payload(expires_at,id,is_block,payload)
            SELECT expires,id,false,body FROM unnest(p_event_ids,p_payloads) i(id,body);
        END IF;
        RETURN array_fill(true,ARRAY[inserted]);
    END IF;
    IF timed AND inserted>0 THEN
        INSERT INTO aq.ttl_payload(expires_at,id,is_block,payload)
        SELECT DISTINCT ON (i.id) expires,i.id,false,i.body
        FROM unnest(p_event_ids,p_payloads) i(id,body)
        JOIN unnest(added) a(id) USING(id) ORDER BY i.id;
    END IF;
    RETURN ARRAY(
        SELECT a.id IS NOT NULL AND row_number() OVER (PARTITION BY i.id ORDER BY i.ord)=1
        FROM unnest(p_event_ids) WITH ORDINALITY i(id,ord)
        LEFT JOIN unnest(added) a(id) USING(id) ORDER BY i.ord
    );
END
$$;
REVOKE ALL ON FUNCTION aq.enqueue_once_mask(bigint,uuid[],text[],interval) FROM PUBLIC;

CREATE OR REPLACE FUNCTION aq.enqueue_once_batch(
    p_lane bigint, p_event_ids uuid[], p_payloads text[], p_ttl interval DEFAULT NULL
) RETURNS integer LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT count(*)::integer FROM unnest(aq.enqueue_once_mask(p_lane,p_event_ids,p_payloads,p_ttl)) v WHERE v
$$;

CREATE OR REPLACE FUNCTION aq.ack_once_batch(p_event_ids uuid[], p_receipts uuid[])
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    matched integer;
    pending tid[];
    changed integer;
BEGIN
    IF p_event_ids IS NULL OR p_receipts IS NULL
       OR cardinality(p_event_ids) NOT BETWEEN 1 AND 10000
       OR cardinality(p_receipts) <> cardinality(p_event_ids)
       OR array_ndims(p_event_ids) <> 1 OR array_ndims(p_receipts) <> 1 THEN
        RAISE EXCEPTION 'provide 1..10000 paired event IDs and receipts' USING ERRCODE = '22023';
    END IF;
    IF array_position(p_event_ids, NULL) IS NOT NULL OR array_position(p_receipts, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'event IDs and receipts cannot be null' USING ERRCODE = '22023';
    END IF;
    IF EXISTS (
        SELECT FROM unnest(p_event_ids, p_receipts) AS i(id, token)
        GROUP BY i.id HAVING count(DISTINCT i.token) > 1
    ) THEN
        RAISE EXCEPTION 'multiple receipts for one event ID' USING ERRCODE = '22023';
    END IF;

    -- Drive one primary-key lookup per distinct input ID in a common lock
    -- order. A table-first join can rescan an entire lane for each input
    -- if the planner still sees the statistics of a recently emptied queue.
    SELECT count(*), array_agg(accepted.ctid) FILTER (WHERE accepted.acked_at IS NULL)
    INTO matched, pending
    FROM (
        SELECT DISTINCT i.id, i.token
        FROM unnest(p_event_ids, p_receipts) AS i(id, token)
        ORDER BY i.id, i.token
    ) AS requested
    CROSS JOIN LATERAL (
        SELECT j.ctid, j.acked_at
        FROM ONLY aq.once_job AS j
        WHERE j.event_id = requested.id AND j.receipt = requested.token
          AND j.failed_at IS NULL
        FOR NO KEY UPDATE OF j
    ) AS accepted;

    -- Physical tuple IDs are safe only while these rows remain locked in
    -- this transaction. Retry hits count as successes without issuing writes.
    IF pending IS NOT NULL THEN
        UPDATE ONLY aq.once_job AS j SET acked_at = clock_timestamp(), payload = NULL
        WHERE j.ctid = ANY(pending);
        GET DIAGNOSTICS changed = ROW_COUNT;
        IF changed <> cardinality(pending) THEN
            RAISE EXCEPTION 'lost a locked ACK row' USING ERRCODE = '40001';
        END IF;
    END IF;
    RETURN matched;
END
$$;

REVOKE ALL ON FUNCTION aq.enqueue_once_batch(bigint, uuid[], text[], interval),
    aq.ack_once_batch(uuid[], uuid[]) FROM PUBLIC;
COMMIT;
