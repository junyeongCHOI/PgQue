BEGIN;
SET LOCAL search_path=pg_catalog,pg_temp;
-- Purge closed UUIDs independently of delivery cleanup.
CREATE OR REPLACE FUNCTION aq._purge_consumer_history(p_limit integer,p_hours integer)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE t timestamptz:=clock_timestamp(); n integer;
BEGIN
    IF p_hours IS NULL OR p_hours NOT BETWEEN 24 AND 876000
        OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 50000 THEN RAISE invalid_parameter_value; END IF;
    WITH old AS MATERIALIZED (
        SELECT e.ctid AS pos FROM aq.shared_event e
        WHERE e.closed_at<=t-make_interval(hours=>p_hours) ORDER BY e.closed_at
        LIMIT p_limit FOR UPDATE SKIP LOCKED
    )
    DELETE FROM aq.shared_event e USING old WHERE e.ctid=old.pos;
    GET DIAGNOSTICS n=ROW_COUNT;
    RETURN n;
END
$$;
REVOKE ALL ON FUNCTION aq._purge_consumer_history(integer,integer) FROM PUBLIC;

-- Unresolved dead letters still pin the original.
CREATE OR REPLACE FUNCTION aq._maintain_consumer_events(p_limit integer,p_hours integer)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' AS $$
DECLARE
    t timestamptz:=clock_timestamp();
    frames bigint[]; ids uuid[]; packed_ids uuid[]; expired_ids uuid[]; packs bigint[]; b record; expanded integer:=0;
    n integer:=0;
    m integer;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 50000 OR p_hours IS NULL OR
       (p_hours<>0 AND p_hours NOT BETWEEN 24 AND 876000) OR
       current_setting('transaction_isolation')<>'read committed' THEN RAISE invalid_parameter_value; END IF;
    IF NOT pg_try_advisory_xact_lock(170525,111) THEN RETURN 0; END IF;
    n:=aq._consumer_timeouts(NULL,p_limit);
    FOR b IN SELECT c.ctid AS pos,c.pack_id,c.group_id,coalesce(c.item_count,cardinality(c.event_ids)) AS items,g.required
        FROM aq.consumer_pack c JOIN aq.consumer_group g ON c.group_id=g.group_id
        WHERE c.state='ready' AND c.expires_at<=t ORDER BY c.expires_at
        LIMIT p_limit FOR UPDATE OF c SKIP LOCKED
    LOOP
        IF b.required THEN
            PERFORM aq._expand_delivery(b.group_id,b.pack_id);
        ELSE
            UPDATE aq.consumer_pack SET state='discarded' WHERE ctid=b.pos;
        END IF;
        expanded:=expanded+b.items;
        EXIT WHEN expanded>=p_limit;
    END LOOP;
    WITH expired AS MATERIALIZED (
        SELECT d.ctid AS pos,(d.attempt>0 OR g.required) AS keep
        FROM aq.consumer_delivery d JOIN aq.consumer_group g ON g.group_id=d.group_id
        WHERE d.state='ready' AND d.expires_at<=t ORDER BY d.expires_at
        LIMIT p_limit FOR UPDATE OF d SKIP LOCKED
    ), retained AS (
        UPDATE aq.consumer_delivery d SET state='dead',reason='expired',failed_at=d.expires_at
        FROM expired r WHERE r.keep AND d.ctid=r.pos
    ), dropped AS (
        -- Optional unissued expirations need no intermediate discarded tuple.
        DELETE FROM aq.consumer_delivery d USING expired r WHERE NOT r.keep AND d.ctid=r.pos
        RETURNING d.event_id
    ) SELECT (SELECT count(*) FROM expired),array_agg(event_id) INTO m,expired_ids FROM dropped;
    n:=n+m;
    WITH settled AS MATERIALIZED (
        SELECT d.ctid AS pos FROM aq.consumer_delivery d WHERE d.state IN ('acked','discarded')
        LIMIT p_limit FOR UPDATE SKIP LOCKED
    ), removed AS (
        DELETE FROM aq.consumer_delivery d USING settled s WHERE d.ctid=s.pos RETURNING d.event_id
    ) SELECT array_agg(event_id) INTO ids FROM removed;
    -- Bound the number of referenced originals, not just the number of packs.
    WITH candidates AS MATERIALIZED (
        SELECT c.ctid AS pos,coalesce(c.item_count,cardinality(c.event_ids)) AS items,c.pack_id,c.group_id
        FROM aq.consumer_pack c WHERE c.state IN ('acked','discarded')
        ORDER BY c.pack_id LIMIT least(p_limit,1000) FOR UPDATE SKIP LOCKED
    ), measured AS (
        SELECT pos,sum(items) OVER (ORDER BY pack_id,group_id ROWS UNBOUNDED PRECEDING)-items AS prior
        FROM candidates
    ), removed AS (
        DELETE FROM aq.consumer_pack c USING measured m WHERE c.ctid=m.pos AND m.prior<p_limit
        RETURNING c.pack_id,c.item_count,c.event_ids
    )
    SELECT coalesce(sum(coalesce(item_count,cardinality(event_ids))),0),
           array_agg(DISTINCT pack_id) FILTER (WHERE item_count IS NOT NULL),
           (SELECT array_agg(x.id) FROM removed r
            CROSS JOIN LATERAL unnest(r.event_ids) x(id) WHERE r.item_count IS NULL)
    INTO m,packs,packed_ids FROM removed;
    IF packs IS NOT NULL THEN
        -- Recheck surviving packs in a new statement after DELETE.
        WITH retired AS (
            DELETE FROM aq.shared_pack s WHERE s.pack_id=ANY(packs) AND NOT EXISTS
                (SELECT FROM aq.consumer_pack c WHERE c.pack_id=s.pack_id)
            RETURNING s.event_ids
        ) SELECT packed_ids||array_agg(x.id) INTO packed_ids
          FROM retired r CROSS JOIN LATERAL unnest(r.event_ids) x(id);
    END IF;
    n:=n+m+coalesce(cardinality(ids),0);
    ids:=ids||packed_ids||expired_ids;
    IF ids IS NOT NULL THEN
        -- Concurrent splits may leave shared IDs until the final event closes.
        WITH closed AS (
            UPDATE aq.shared_event e SET payload=NULL,closed_at=t
            WHERE e.event_id=ANY(ids) AND e.closed_at IS NULL AND NOT EXISTS
              (SELECT FROM aq.consumer_delivery d WHERE d.event_id=e.event_id)
              AND (e.pack_id IS NULL OR NOT EXISTS(SELECT FROM aq.consumer_pack c WHERE c.pack_id=e.pack_id))
            RETURNING e.pack_id,e.frame_index
        ), released AS (
            DELETE FROM aq.shared_pack s
            WHERE s.pack_id IN (SELECT pack_id FROM closed WHERE pack_id IS NOT NULL)
        )
        SELECT array_agg(pack_id) FILTER (WHERE frame_index IS NOT NULL) INTO frames FROM closed;
        IF frames IS NOT NULL THEN
            -- Update each frame once per cleanup slice.
            WITH delta AS MATERIALIZED (
                SELECT id,count(*)::integer AS n FROM unnest(frames) id GROUP BY id
            ), partial AS (
                UPDATE aq.shared_frame f SET remaining=f.remaining-d.n
                FROM delta d WHERE f.frame_id=d.id AND f.remaining>d.n
            )
            DELETE FROM aq.shared_frame f USING delta d WHERE f.frame_id=d.id AND f.remaining=d.n;
        END IF;
    END IF;
    IF p_hours>0 THEN
        m:=aq._purge_consumer_history(p_limit,p_hours);
        n:=n+m;
    END IF;
    RETURN n;
END
$$;
-- On-demand cleanup preserves the configured deduplication window.
CREATE OR REPLACE FUNCTION aq.maintain_consumer_events(p_limit integer DEFAULT 5000)
RETURNS integer LANGUAGE sql SET search_path=pg_catalog,pg_temp AS $$
    SELECT aq._maintain_consumer_events(p_limit,0)
$$;
CREATE OR REPLACE PROCEDURE aq.run_consumer_maintenance(p_history_hours integer DEFAULT 24)
LANGUAGE plpgsql AS $$
DECLARE stop_at timestamptz:=clock_timestamp()+interval '8 seconds'; n integer;
BEGIN
    LOOP
        n:=aq._maintain_consumer_events(5000,p_history_hours);
        COMMIT;
        EXIT WHEN n<5000 OR clock_timestamp()>=stop_at;
        PERFORM pg_sleep(0.002);
    END LOOP;
END
$$;
REVOKE ALL ON FUNCTION aq._maintain_consumer_events(integer,integer),aq.maintain_consumer_events(integer) FROM PUBLIC;
REVOKE ALL ON PROCEDURE aq.run_consumer_maintenance(integer) FROM PUBLIC;
COMMIT;
