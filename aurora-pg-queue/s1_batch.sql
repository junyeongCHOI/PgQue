-- The single-message and grouped producer share the same ID ledger, shards
-- and worker API. An array of booleans preserves each caller's result.
BEGIN;
CREATE OR REPLACE FUNCTION aq.s1_put_batch(
    p_lane bigint,p_ids uuid[],p_payloads bytea[],p_at timestamptz[] DEFAULT NULL,p_ttl interval DEFAULT NULL
) RETURNS boolean[] LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' SET plan_cache_mode=force_generic_plan AS $$
DECLARE
    n integer:=cardinality(p_ids);
    t timestamptz:=statement_timestamp();
    cold boolean;
    fresh uuid[];
    historical uuid[];
    ok boolean;
    expired_key boolean;
    missing timestamptz[];
    h timestamptz;
    mask boolean[];
BEGIN
    IF p_lane IS NULL OR n IS NULL OR n NOT BETWEEN 1 AND 1000
       OR cardinality(p_payloads) IS DISTINCT FROM n OR (p_at IS NOT NULL AND cardinality(p_at)<>n)
       OR array_ndims(p_ids)<>1 OR array_ndims(p_payloads)<>1 OR array_ndims(p_at)<>1
       OR array_position(p_payloads,NULL) IS NOT NULL
       OR (SELECT count(DISTINCT id) FROM unnest(p_ids) id)<>n
       OR NOT isfinite(p_ttl) OR p_ttl<=interval '0' OR extract(year FROM p_ttl)<>0 OR extract(month FROM p_ttl)<>0
       OR EXISTS(SELECT FROM unnest(p_at) v WHERE NOT isfinite(v) OR NOT isfinite(v+p_ttl)) THEN
        RAISE EXCEPTION 'expected 1..1000 distinct IDs, bodies and optional UTC schedules' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 's1_put_batch requires READ COMMITTED' USING ERRCODE='0A000';
    END IF;
    SELECT CASE WHEN l.hibernate THEN aq._still_cold(l.quota_keys) ELSE false END INTO cold
        FROM aq.lane l WHERE l.lane_id=p_lane AND l.accepting FOR KEY SHARE;
    IF NOT FOUND THEN
        PERFORM aq._check_group_publish(p_lane);
        RAISE foreign_key_violation USING MESSAGE='missing queue lane';
    END IF;
    IF p_ttl IS NOT NULL AND EXISTS (SELECT FROM unnest(p_at) v WHERE v+p_ttl<t) THEN
        LOCK TABLE ONLY aq.s1_body IN ROW EXCLUSIVE MODE;
    END IF;
    -- Acquire overlapping unique keys in a common order. Do not write a
    -- payload until the active and compacted versions have been reconciled.
    WITH added AS (
        INSERT INTO aq.s1_job(shard,lane_id,event_id,scheduled_at,expires_at,slot,signature,hibernated)
        SELECT get_byte(sha256(uuid_send(i.id)),0)&15,p_lane,i.id,i.due,coalesce(i.due,t)+p_ttl,
               CASE WHEN b.starts_at IS NULL THEN 'infinity'::timestamptz ELSE coalesce(i.due,t)+p_ttl END,
               sha256(i.body),cold
        FROM unnest(p_ids,p_payloads,p_at) i(id,body,due)
        LEFT JOIN aq.s1_hour b ON b.starts_at=date_trunc('hour',coalesce(i.due,t)+p_ttl)
        ORDER BY i.id ON CONFLICT(event_id) DO NOTHING
        RETURNING event_id
    ) SELECT coalesce(array_agg(event_id),'{}') INTO fresh FROM added;

    -- This statement needs a fresh snapshot after waiting for other writers
    -- or the history compactor. Probe old partitions only below the v7 fence.
    WITH checks AS MATERIALIZED (
        SELECT i.id,i.due,i.ord,a.id IS NOT NULL AS won,aq._s1_id_ms(i.id) AS ms,
               f.max_v7,f.first_v7_ms
        FROM unnest(p_ids,p_at) WITH ORDINALITY i(id,due,ord)
        LEFT JOIN unnest(fresh) a(id) USING(id) CROSS JOIN aq.s1_floor f WHERE f.singleton
    ), matched AS (
        SELECT i.*,o.event_id AS prev,o.lane_id AS old_lane,o.scheduled_at AS old_due,o.signature AS sig
        FROM checks i LEFT JOIN LATERAL (
            SELECT j.event_id,j.lane_id,j.scheduled_at,j.signature FROM aq.s1_job j WHERE NOT i.won AND j.event_id=i.id
            UNION ALL
            SELECT r.event_id,r.lane_id,r.scheduled_at,r.signature FROM aq.s1_recent r
              WHERE (i.ms<0 OR i.id<=i.max_v7) AND r.event_id=i.id
            UNION ALL
            SELECT d.event_id,d.lane_id,d.scheduled_at,d.signature FROM aq.s1_history d
              WHERE (i.ms<0 OR i.id<=i.max_v7) AND d.event_id=i.id LIMIT 1
        ) o ON true
    )
    SELECT array_agg(won AND prev IS NULL ORDER BY ord),
        array_agg(id) FILTER (WHERE won AND prev IS NOT NULL),
        bool_and(CASE WHEN prev IS NULL THEN won ELSE old_lane=p_lane AND old_due IS NOT DISTINCT FROM due
                                               AND sig=sha256(p_payloads[array_lower(p_payloads,1)+ord::integer-1]) END),
        bool_or(prev IS NULL AND ms>=0 AND ms<first_v7_ms)
      INTO mask,historical,ok,expired_key FROM matched;
    IF ok IS DISTINCT FROM true OR expired_key OR cardinality(mask)<>n THEN
        RAISE EXCEPTION 'event ID conflict or retired UUIDv7 in batch' USING ERRCODE='22023';
    END IF;
    IF historical IS NOT NULL THEN
        DELETE FROM aq.s1_job WHERE event_id=ANY(historical);
    END IF;
    IF cardinality(fresh)=coalesce(cardinality(historical),0) THEN RETURN mask; END IF;
    -- A sparse request cannot create a thousand partitions in one commit.
    -- Remaining schedules use the same cold storage and expiration path as
    -- a single job outside preallocated hours.
    IF p_at IS NOT NULL AND p_ttl IS NOT NULL THEN
        SELECT array_agg(DISTINCT date_trunc('hour',j.expires_at)) INTO missing
        FROM aq.s1_job j WHERE j.event_id=ANY(fresh) AND j.slot='infinity'
            AND j.scheduled_at IS NOT NULL AND j.expires_at>=t;
        IF missing IS NOT NULL THEN
            FOREACH h IN ARRAY missing[1:8] LOOP PERFORM aq.prepare_s1_hours(h,1); END LOOP;
            UPDATE aq.s1_job SET slot=expires_at WHERE event_id=ANY(fresh) AND slot='infinity'
                AND scheduled_at IS NOT NULL AND expires_at>=t
                AND date_trunc('hour',expires_at)=ANY(missing[1:8]);
        END IF;
    END IF;
    INSERT INTO aq.s1_body(slot,event_id,payload)
    SELECT j.slot,i.id,i.body FROM unnest(p_ids,p_payloads,mask) i(id,body,won)
    JOIN aq.s1_job j ON j.event_id=i.id WHERE i.won;
    RETURN mask;
END
$$;
REVOKE ALL ON FUNCTION aq.s1_put_batch(bigint,uuid[],bytea[],timestamptz[],interval) FROM PUBLIC;
COMMIT;
