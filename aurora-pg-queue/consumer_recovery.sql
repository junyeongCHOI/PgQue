BEGIN;
SET LOCAL search_path=pg_catalog,pg_temp;
-- Measure retries from failure or deadline, regardless of scheduler lag.
CREATE OR REPLACE FUNCTION aq._consumer_retry(p_delay interval,p_ceiling interval,p_attempt integer)
RETURNS interval LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT pg_catalog.make_interval(secs=>least(extract(epoch FROM p_ceiling)::float8,
        extract(epoch FROM p_delay)::float8*pg_catalog.power(2::float8,least(40,p_attempt-1))))
$$;

CREATE OR REPLACE FUNCTION aq.fail_events(p_lane bigint,p_name text,p_receipts uuid[],p_error text)
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET TimeZone='UTC' SET plan_cache_mode=force_generic_plan AS $$
DECLARE g aq.consumer_group%ROWTYPE; n integer;
BEGIN
    IF p_error IS NULL OR octet_length(p_error) NOT BETWEEN 1 AND 2048 OR p_receipts IS NULL
        OR cardinality(p_receipts) NOT BETWEEN 1 AND 1000 OR array_ndims(p_receipts)<>1
        OR array_position(p_receipts,NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'expected receipts and 1..2048 error bytes' USING ERRCODE='22023';
    END IF;
    SELECT * INTO STRICT g FROM aq.consumer_group WHERE lane_id=p_lane AND group_name=p_name;
    PERFORM aq._expand_tickets(g.group_id,p_receipts);
    WITH locked AS MATERIALIZED (
        SELECT d.ctid AS pos,d.ack_due_at,d.attempt,d.expires_at FROM aq.consumer_delivery d
        WHERE d.group_id=g.group_id AND d.receipt=ANY(p_receipts) AND d.state='inflight'
        ORDER BY d.event_id FOR UPDATE
    ), checked AS MATERIALIZED (
        SELECT r.*,clock_timestamp() AS t FROM locked r
    ), decisions AS MATERIALIZED (
        SELECT c.*,c.t+aq._consumer_retry(g.retry_delay,g.retry_max,c.attempt) AS due
        FROM checked c WHERE c.ack_due_at>c.t
    )
    UPDATE aq.consumer_delivery d SET
        state=CASE WHEN r.attempt<=g.max_retries AND (r.expires_at IS NULL OR r.due<r.expires_at)
            THEN 'ready' ELSE 'dead' END,
        reason=p_error,failed_at=r.t,visible_at=r.due,ack_due_at=NULL,receipt=NULL
    FROM decisions r WHERE d.ctid=r.pos;
    GET DIAGNOSTICS n=ROW_COUNT;
    RETURN n;
END
$$;

CREATE OR REPLACE FUNCTION aq._consumer_timeouts(p_group bigint,p_limit integer) RETURNS integer
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' AS $$
DECLARE t timestamptz:=clock_timestamp(); n integer;
BEGIN
    PERFORM aq._expand_overdue(p_group,p_limit);
    WITH due AS MATERIALIZED (
        SELECT d.ctid AS pos,d.group_id,d.attempt,d.ack_due_at,d.expires_at FROM aq.consumer_delivery d
        WHERE d.state='inflight' AND d.ack_due_at<=t AND (p_group IS NULL OR d.group_id=p_group)
        ORDER BY d.ack_due_at LIMIT p_limit FOR UPDATE SKIP LOCKED
    ), decisions AS MATERIALIZED (
        SELECT r.*,g.max_retries,r.ack_due_at+aq._consumer_retry(g.retry_delay,g.retry_max,r.attempt) AS next_try
        FROM due r JOIN aq.consumer_group g ON g.group_id=r.group_id
    )
    UPDATE aq.consumer_delivery d SET
        state=CASE WHEN r.attempt<=r.max_retries AND (r.expires_at IS NULL OR
             greatest(t,r.next_try)<r.expires_at) THEN 'ready' ELSE 'dead' END,
        visible_at=r.next_try,reason='ack_timeout',failed_at=r.ack_due_at,ack_due_at=NULL,receipt=NULL
    FROM decisions r WHERE d.ctid=r.pos;
    GET DIAGNOSTICS n=ROW_COUNT;
    RETURN n;
END
$$;

CREATE OR REPLACE FUNCTION aq.consumer_dead_letters_wire(p_lane bigint,p_name text,p_limit integer DEFAULT 100)
RETURNS TABLE(event_id uuid,event_type text,payload bytea,attempt integer,reason text,
    failed_at timestamptz,worker text,scheduled_at timestamptz,expires_at timestamptz,
    frame_id bigint,frame_index integer,frame_data bytea)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' AS $$
DECLARE g aq.consumer_group%ROWTYPE; t timestamptz:=clock_timestamp();
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000 THEN RAISE invalid_parameter_value; END IF;
    SELECT * INTO STRICT g FROM aq.consumer_group WHERE lane_id=p_lane AND group_name=p_name;
    -- Read-only including terminal timeouts even before the next scheduler tick.
    RETURN QUERY WITH failed AS (
        SELECT d.event_id,d.attempt,d.reason,d.failed_at,d.worker FROM aq.consumer_delivery d
        WHERE d.group_id=g.group_id AND d.state='dead'
        UNION ALL
        SELECT d.event_id,d.attempt,'ack_timeout',d.ack_due_at,d.worker FROM aq.consumer_delivery d
        WHERE d.group_id=g.group_id AND d.state='inflight' AND d.ack_due_at<=t
          AND (d.attempt>g.max_retries OR d.expires_at<=greatest(t,d.ack_due_at+
              aq._consumer_retry(g.retry_delay,g.retry_max,d.attempt)))
        UNION ALL
        SELECT d.event_id,d.attempt,'expired',d.expires_at,d.worker FROM aq.consumer_delivery d
        WHERE d.group_id=g.group_id AND d.state='ready' AND d.expires_at<=t AND (g.required OR d.attempt>0)
        UNION ALL
        SELECT x.id,1,'ack_timeout',b.ack_due_at,b.worker FROM aq.consumer_pack b
        LEFT JOIN aq.shared_pack s ON s.pack_id=b.pack_id
        CROSS JOIN LATERAL unnest(coalesce(b.event_ids,s.event_ids)) x(id)
        WHERE b.group_id=g.group_id AND b.state='inflight' AND b.ack_due_at<=t
          AND (g.max_retries=0 OR b.expires_at<=greatest(t,b.ack_due_at+g.retry_delay))
        UNION ALL
        SELECT x.id,0,'expired',b.expires_at,NULL FROM aq.consumer_pack b
        LEFT JOIN aq.shared_pack s ON s.pack_id=b.pack_id
        CROSS JOIN LATERAL unnest(coalesce(b.event_ids,s.event_ids)) x(id)
        WHERE g.required AND b.group_id=g.group_id AND b.state='ready' AND b.expires_at<=t
    ), page AS MATERIALIZED (
        SELECT f.* FROM failed f ORDER BY f.failed_at,f.event_id LIMIT p_limit
    )
    SELECT f.event_id,e.event_type,e.payload,f.attempt,f.reason,f.failed_at,f.worker,
           e.scheduled_at,e.expires_at,
           CASE WHEN e.frame_index IS NOT NULL THEN e.pack_id END,e.frame_index::integer,
           CASE WHEN e.frame_index IS NOT NULL AND
                row_number() OVER (PARTITION BY e.pack_id ORDER BY f.failed_at,f.event_id)=1
             THEN (SELECT z.data FROM aq.shared_frame z WHERE z.frame_id=e.pack_id) END
    FROM page f JOIN aq.shared_event e ON e.event_id=f.event_id
    ORDER BY f.failed_at,f.event_id;
END
$$;

REVOKE ALL ON FUNCTION aq.consumer_dead_letters_wire(bigint,text,integer) FROM PUBLIC;

CREATE OR REPLACE FUNCTION aq.consumer_dead_letters(p_lane bigint,p_name text,p_limit integer DEFAULT 100)
RETURNS TABLE(event_id uuid,event_type text,payload bytea,attempt integer,reason text,
    failed_at timestamptz,worker text,scheduled_at timestamptz,expires_at timestamptz)
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT w.event_id,w.event_type,CASE WHEN w.frame_id IS NULL THEN w.payload ELSE aq._wire_required() END,
           w.attempt,w.reason,w.failed_at,w.worker,w.scheduled_at,w.expires_at
    FROM aq.consumer_dead_letters_wire(p_lane,p_name,p_limit) w
$$;

-- Redrive one subscription without extending the original TTL.
CREATE OR REPLACE FUNCTION aq._resolve_delivery(p_lane bigint,p_name text,p_ids uuid[],p_replay boolean)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' AS $$
DECLARE g aq.consumer_group%ROWTYPE; n integer; pack bigint;
BEGIN
    IF p_ids IS NULL OR cardinality(p_ids) NOT BETWEEN 1 AND 1000 OR array_ndims(p_ids)<>1
       OR array_position(p_ids,NULL) IS NOT NULL THEN RAISE invalid_parameter_value; END IF;
    SELECT * INTO STRICT g FROM aq.consumer_group WHERE lane_id=p_lane AND group_name=p_name;
    FOR pack IN SELECT b.pack_id FROM aq.consumer_pack b WHERE b.group_id=g.group_id
        AND b.pack_id IN (SELECT e.pack_id FROM aq.shared_event e WHERE e.event_id=ANY(p_ids))
        AND ((b.state='inflight' AND b.ack_due_at<=clock_timestamp()) OR
             (b.state='ready' AND b.expires_at<=clock_timestamp()))
        ORDER BY b.pack_id FOR UPDATE
    LOOP
        PERFORM aq._expand_delivery(g.group_id,pack);
    END LOOP;
    WITH locked AS MATERIALIZED (
        SELECT d.ctid AS pos,d.state,d.ack_due_at,d.attempt,d.expires_at
        FROM aq.consumer_delivery d WHERE d.group_id=g.group_id AND d.event_id=ANY(p_ids)
        ORDER BY d.event_id FOR UPDATE
    ), checked AS MATERIALIZED (SELECT r.*,clock_timestamp() AS t FROM locked r)
    UPDATE aq.consumer_delivery d SET
        state=CASE WHEN p_replay THEN 'ready' ELSE 'discarded' END,
        attempt=CASE WHEN p_replay THEN 0 ELSE d.attempt END,
        receipt=NULL,ack_due_at=NULL,visible_at=r.t,reason=NULL,worker=NULL,failed_at=NULL
    FROM checked r WHERE d.ctid=r.pos AND (NOT p_replay OR r.expires_at IS NULL OR r.expires_at>r.t)
      AND (r.state='dead' OR (r.state='ready' AND r.expires_at<=r.t AND (g.required OR r.attempt>0))
        OR (r.state='inflight' AND r.ack_due_at<=r.t AND (r.attempt>g.max_retries OR
          r.expires_at<=greatest(r.t,r.ack_due_at+aq._consumer_retry(g.retry_delay,g.retry_max,r.attempt)))));
    GET DIAGNOSTICS n=ROW_COUNT;
    RETURN n;
END
$$;
CREATE OR REPLACE FUNCTION aq.redrive_events(p_lane bigint,p_name text,p_ids uuid[])
RETURNS integer LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT aq._resolve_delivery(p_lane,p_name,p_ids,true)
$$;
CREATE OR REPLACE FUNCTION aq.discard_events(p_lane bigint,p_name text,p_ids uuid[])
RETURNS integer LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT aq._resolve_delivery(p_lane,p_name,p_ids,false)
$$;

REVOKE ALL ON FUNCTION aq._consumer_retry(interval,interval,integer),aq._consumer_timeouts(bigint,integer),
    aq.fail_events(bigint,text,uuid[],text),aq.consumer_dead_letters(bigint,text,integer),
    aq._resolve_delivery(bigint,text,uuid[],boolean),aq.redrive_events(bigint,text,uuid[]),
    aq.discard_events(bigint,text,uuid[]) FROM PUBLIC;
COMMIT;
