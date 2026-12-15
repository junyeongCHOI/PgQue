-- Claims and quota reservations roll back together.
BEGIN;
SET LOCAL search_path=pg_catalog,pg_temp;
CREATE OR REPLACE FUNCTION aq.consume_events_wire(p_lane bigint,p_name text,p_limit integer DEFAULT 1,
    p_scheduled boolean DEFAULT false,p_worker text DEFAULT NULL)
RETURNS TABLE(event_id uuid,event_type text,payload bytea,receipt uuid,attempt integer,
    scheduled_at timestamptz,expires_at timestamptz,ack_due_at timestamptz,
    frame_id bigint,frame_index integer,frame_data bytea)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET TimeZone='UTC'
-- Avoid caching a sequential scan while the UUID ledger is empty.
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE
    g record;
    budget aq.consumer_budget%ROWTYPE;
    starts timestamptz;
    spent bigint;
    t timestamptz;
    due timestamptz;
    expiry timestamptz;
    id uuid;
    pos tid;
    positions tid[];
    wanted integer;
    n integer;
    checked boolean:=false;
    b aq.consumer_pack%ROWTYPE;
    prefix text;
    frame_kind text;
    packed boolean;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000 OR p_scheduled IS NULL
        OR octet_length(p_worker) NOT BETWEEN 1 AND 128
        OR p_worker COLLATE "C" ~ '^[[:space:]]|[[:space:]]$|[[:cntrl:]]' THEN
        RAISE EXCEPTION 'invalid consumer limit, mode or worker' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'consumption requires READ COMMITTED' USING ERRCODE='0A000';
    END IF;
    SELECT l.quota_keys,c.group_id,c.paused,c.ack_timeout,c.capacity,c.window_seconds INTO STRICT g
    FROM aq.lane l JOIN aq.consumer_group c ON c.lane_id=l.lane_id
    WHERE l.lane_id=p_lane AND c.group_name=p_name FOR KEY SHARE OF l FOR SHARE OF c;
    IF g.paused THEN RETURN; END IF;
    LOOP
        t:=clock_timestamp();
        SELECT c.* INTO b FROM aq.consumer_pack c
        WHERE c.group_id=g.group_id AND c.state='ready' AND c.scheduled=p_scheduled
          AND c.visible_at<=t AND (c.expires_at IS NULL OR c.expires_at>t)
          -- Check the oldest split item once per claim.
          AND c.visible_at<=coalesce((
              SELECT d.visible_at FROM aq.consumer_delivery d WHERE d.group_id=g.group_id
                AND d.scheduled=p_scheduled AND d.state='ready' AND d.visible_at<=t
                AND (d.expires_at IS NULL OR d.expires_at>t)
              ORDER BY d.visible_at LIMIT 1),'infinity'::timestamptz)
        ORDER BY c.visible_at LIMIT 1 FOR UPDATE OF c SKIP LOCKED;
        packed:=FOUND;
        IF packed THEN
            due:=b.visible_at;
            expiry:=b.expires_at;
            wanted:=least(p_limit,coalesce(b.item_count,cardinality(b.event_ids)));
        ELSIF p_limit=1 THEN
            SELECT d.ctid,d.visible_at,d.expires_at INTO pos,due,expiry
            FROM aq.consumer_delivery d WHERE d.group_id=g.group_id AND d.state='ready'
              AND d.scheduled=p_scheduled AND d.visible_at<=t AND (d.expires_at IS NULL OR d.expires_at>t)
            ORDER BY d.visible_at LIMIT 1 FOR UPDATE SKIP LOCKED;
            wanted:=CASE WHEN FOUND THEN 1 ELSE 0 END;
        ELSE
            SELECT array_agg(tk.pos),max(tk.ready),min(tk.ex) INTO positions,due,expiry FROM (
                SELECT d.ctid AS pos,d.visible_at AS ready,d.expires_at AS ex
                FROM aq.consumer_delivery d WHERE d.group_id=g.group_id AND d.state='ready'
                  AND d.scheduled=p_scheduled AND d.visible_at<=t AND (d.expires_at IS NULL OR d.expires_at>t)
                ORDER BY d.visible_at LIMIT p_limit FOR UPDATE SKIP LOCKED
            ) tk;
            wanted:=coalesce(cardinality(positions),0);
        END IF;
        EXIT WHEN wanted>0;
        -- An empty poll can resolve timeouts without waiting for cron.
        IF checked THEN RETURN; END IF;
        IF NOT EXISTS(SELECT FROM aq.consumer_pack c WHERE c.state='inflight' AND c.ack_due_at<=t AND c.group_id=g.group_id)
          AND NOT EXISTS(SELECT FROM aq.consumer_delivery d WHERE d.state='inflight'
            AND d.ack_due_at<=t AND d.group_id=g.group_id) THEN RETURN; END IF;
        PERFORM aq._consumer_timeouts(g.group_id,least(1000,greatest(32,p_limit)));
        checked:=true;
    END LOOP;
    IF g.capacity IS NULL THEN
        IF cardinality(g.quota_keys)=0 THEN
            t:=clock_timestamp();
            IF due>t OR expiry<=t THEN RETURN; END IF;
            n:=wanted;
        ELSE
            SELECT q.granted,q.admitted_at INTO STRICT n,t FROM aq._scale_take(
                p_lane,pg_backend_pid() & 15,wanted,due,expiry) q;
        END IF;
    ELSE
        -- Lock the subscriber first and recheck its window after shared quota locks.
        SELECT * INTO STRICT budget FROM aq.consumer_budget cb WHERE cb.group_id=g.group_id FOR NO KEY UPDATE;
        t:=clock_timestamp();
        IF due>t OR expiry<=t OR budget.hold_until>t THEN RETURN; END IF;
        starts:=date_bin(make_interval(secs=>g.window_seconds),t,'epoch'::timestamptz);
        IF budget.window_start>starts THEN RETURN; END IF;
        spent:=CASE WHEN budget.window_start=starts THEN budget.used ELSE 0 END;
        IF spent>=g.capacity THEN RETURN; END IF;
        n:=least(wanted,g.capacity-spent)::integer;
        IF cardinality(g.quota_keys)>0 THEN
            SELECT q.granted,q.admitted_at INTO STRICT n,t FROM aq._scale_take(
                p_lane,pg_backend_pid() & 15,n,greatest(due,starts,budget.hold_until),
                least(expiry,starts+make_interval(secs=>g.window_seconds))) q;
        END IF;
        IF n>0 THEN
            UPDATE aq.consumer_budget cb SET used=spent+n,window_start=starts WHERE cb.group_id=g.group_id;
        END IF;
    END IF;
    IF n<=0 THEN RETURN; END IF;
    ack_due_at:=t+g.ack_timeout;
    IF packed AND b.event_ids IS NULL THEN
        SELECT s.event_ids,s.frame_type INTO STRICT b.event_ids,frame_kind
        FROM aq.shared_pack s WHERE s.pack_id=b.pack_id;
    END IF;
    IF packed AND n=cardinality(b.event_ids) THEN
        prefix:=left(overlay(gen_random_uuid()::text placing '8' from 15 for 1),33);
        UPDATE aq.consumer_pack c SET state='inflight',ticket=prefix,worker=p_worker,
            ack_due_at=consume_events_wire.ack_due_at
        WHERE c.group_id=g.group_id AND c.pack_id=b.pack_id;
        IF NOT FOUND THEN RAISE serialization_failure; END IF;
        IF frame_kind IS NOT NULL THEN
            -- A ready pack pins all members in their original order.
            SELECT f.data INTO STRICT frame_data FROM aq.shared_frame f
            WHERE f.frame_id=b.pack_id AND f.remaining=n;
            RETURN QUERY SELECT x.id,frame_kind,''::bytea,aq._item_ticket(prefix,x.i::integer),
                 1,CASE WHEN b.scheduled THEN b.visible_at END,b.expires_at,consume_events_wire.ack_due_at,
                 b.pack_id,x.i::integer-1,CASE WHEN x.i=1 THEN consume_events_wire.frame_data END
            FROM unnest(b.event_ids) WITH ORDINALITY x(id,i);
            RETURN;
        END IF;
        RETURN QUERY SELECT e.event_id,e.event_type,e.payload,aq._item_ticket(prefix,x.i::integer),
             1,e.scheduled_at,e.expires_at,consume_events_wire.ack_due_at,
             CASE WHEN e.frame_index IS NOT NULL THEN e.pack_id END,e.frame_index::integer,
             CASE WHEN x.i=1 AND e.frame_index IS NOT NULL THEN
                 (SELECT f.data FROM aq.shared_frame f WHERE f.frame_id=e.pack_id) END
        FROM unnest(b.event_ids) WITH ORDINALITY x(id,i)
        JOIN aq.shared_event e ON e.event_id=x.id WHERE e.payload IS NOT NULL ORDER BY x.i;
        GET DIAGNOSTICS wanted=ROW_COUNT;
        IF wanted<>n THEN RAISE EXCEPTION 'incomplete packed delivery'; END IF;
        RETURN;
    ELSIF packed THEN
        -- Split this subscription only. Its permits are already charged.
        PERFORM aq._expand_delivery(g.group_id,b.pack_id);
        SELECT array_agg(d.ctid ORDER BY x.i) INTO positions
        FROM unnest(b.event_ids) WITH ORDINALITY x(id,i)
        JOIN aq.consumer_delivery d ON d.event_id=x.id AND d.group_id=g.group_id;
        IF cardinality(positions) IS DISTINCT FROM cardinality(b.event_ids) THEN RAISE serialization_failure; END IF;
        pos:=positions[1];
    END IF;
    IF p_limit=1 THEN
        receipt:=gen_random_uuid();
        UPDATE aq.consumer_delivery d SET state='inflight',receipt=consume_events_wire.receipt,
            ack_due_at=consume_events_wire.ack_due_at,worker=p_worker,attempt=d.attempt+1,reason=NULL,failed_at=NULL
        WHERE d.ctid=pos RETURNING d.event_id,d.attempt INTO STRICT id,attempt;
        SELECT e.event_id,e.event_type,e.payload,e.scheduled_at,e.expires_at,
               CASE WHEN e.frame_index IS NOT NULL THEN e.pack_id END,e.frame_index
        INTO STRICT event_id,event_type,payload,scheduled_at,expires_at,frame_id,frame_index FROM aq.shared_event e WHERE e.event_id=id;
        IF payload IS NULL THEN RAISE EXCEPTION 'missing shared payload'; END IF;
        IF frame_id IS NOT NULL THEN
            SELECT f.data INTO STRICT frame_data FROM aq.shared_frame f WHERE f.frame_id=consume_events_wire.frame_id;
        END IF;
        RETURN NEXT;
    ELSE
        RETURN QUERY WITH issued AS (
            UPDATE aq.consumer_delivery d SET state='inflight',receipt=gen_random_uuid(),
                ack_due_at=consume_events_wire.ack_due_at,worker=p_worker,attempt=d.attempt+1,reason=NULL,failed_at=NULL
            FROM unnest(positions[1:n]) x(loc) WHERE d.ctid=x.loc
            RETURNING d.event_id,d.receipt,d.attempt,d.ack_due_at
        )
        SELECT i.event_id,e.event_type,e.payload,i.receipt,i.attempt,e.scheduled_at,e.expires_at,i.ack_due_at,
               CASE WHEN e.frame_index IS NOT NULL THEN e.pack_id END,e.frame_index::integer,
               CASE WHEN e.frame_index IS NOT NULL AND row_number() OVER (PARTITION BY e.pack_id)=1
                   THEN (SELECT f.data FROM aq.shared_frame f WHERE f.frame_id=e.pack_id) END
        FROM issued i JOIN aq.shared_event e ON e.event_id=i.event_id WHERE e.payload IS NOT NULL;
        GET DIAGNOSTICS wanted=ROW_COUNT;
        IF wanted<>n THEN RAISE EXCEPTION 'incomplete delivery'; END IF;
    END IF;
END
$$;

REVOKE ALL ON FUNCTION aq.consume_events_wire(bigint,text,integer,boolean,text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION aq.consume_events(p_lane bigint,p_name text,p_limit integer DEFAULT 1,
    p_scheduled boolean DEFAULT false,p_worker text DEFAULT NULL)
RETURNS TABLE(event_id uuid,event_type text,payload bytea,receipt uuid,attempt integer,
    scheduled_at timestamptz,expires_at timestamptz,ack_due_at timestamptz)
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT w.event_id,w.event_type,CASE WHEN w.frame_id IS NULL THEN w.payload ELSE aq._wire_required() END,
           w.receipt,w.attempt,w.scheduled_at,w.expires_at,w.ack_due_at
    FROM aq.consume_events_wire(p_lane,p_name,p_limit,p_scheduled,p_worker) w
$$;

CREATE OR REPLACE FUNCTION aq.ack_events(p_lane bigint,p_name text,p_receipts uuid[])
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET plan_cache_mode=force_generic_plan AS $$
DECLARE r1 record; first_ticket uuid; prefix text; gid bigint; n integer; amount integer:=cardinality(p_receipts);
BEGIN
    IF amount IS NULL OR amount NOT BETWEEN 1 AND 1000 OR array_ndims(p_receipts)<>1
        OR array_position(p_receipts,NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'expected 1..1000 receipts' USING ERRCODE='22023';
    END IF;
    SELECT g.group_id INTO STRICT gid FROM aq.consumer_group g WHERE g.lane_id=p_lane AND g.group_name=p_name;
    first_ticket:=p_receipts[array_lower(p_receipts,1)];
    IF get_byte(uuid_send(first_ticket),6)>>4=8 AND amount>1 THEN
        prefix:=left(first_ticket::text,33);
        -- Only a complete, ordered receipt list qualifies for the fast path.
        IF NOT EXISTS (SELECT FROM unnest(p_receipts) WITH ORDINALITY x(val,i)
              WHERE x.val<>aq._item_ticket(prefix,x.i::integer)) THEN
            SELECT c.ctid AS pos,c.state,c.ack_due_at INTO r1 FROM aq.consumer_pack c
            WHERE c.group_id=gid AND c.ticket=prefix AND coalesce(c.item_count,cardinality(c.event_ids))=amount FOR UPDATE;
            IF FOUND THEN
                IF r1.state='acked' THEN RETURN amount; END IF;
                IF r1.state<>'inflight' OR r1.ack_due_at<=clock_timestamp() THEN RETURN 0; END IF;
                UPDATE aq.consumer_pack SET state='acked',ack_due_at=NULL WHERE ctid=r1.pos;
                IF NOT FOUND THEN RAISE serialization_failure; END IF;
                RETURN amount;
            END IF;
        END IF;
    END IF;
    IF get_byte(uuid_send(first_ticket),6)>>4=8 OR (amount>1 AND EXISTS (
        SELECT FROM unnest(p_receipts) r WHERE get_byte(uuid_send(r),6)>>4=8)) THEN
        PERFORM aq._expand_tickets(gid,p_receipts);
    END IF;
    IF amount=1 THEN
        SELECT d.ctid AS pos,d.state,d.ack_due_at INTO r1 FROM aq.consumer_delivery d
        WHERE d.receipt=p_receipts[array_lower(p_receipts,1)] AND d.group_id=gid FOR UPDATE;
        IF NOT FOUND THEN RETURN 0; END IF;
        IF r1.state='acked' THEN RETURN 1; END IF;
        IF r1.state<>'inflight' OR r1.ack_due_at<=clock_timestamp() THEN RETURN 0; END IF;
        UPDATE aq.consumer_delivery d SET state='acked',ack_due_at=NULL WHERE d.ctid=r1.pos;
        IF NOT FOUND THEN RAISE serialization_failure; END IF;
        RETURN 1;
    END IF;
    WITH locked AS MATERIALIZED (
        SELECT d.ctid AS pos,d.state,d.ack_due_at FROM aq.consumer_delivery d
        WHERE d.receipt=ANY(p_receipts) AND d.group_id=gid AND d.state IN ('inflight','acked')
        ORDER BY d.event_id FOR UPDATE
    ), changed AS (
        UPDATE aq.consumer_delivery d SET state='acked',ack_due_at=NULL
        FROM locked r WHERE d.ctid=r.pos AND r.state='inflight' AND r.ack_due_at>clock_timestamp() RETURNING 1
    )
    SELECT ((SELECT count(*) FROM changed)+(SELECT count(*) FROM locked WHERE state='acked'))::integer INTO n;
    RETURN n;
END
$$;
REVOKE ALL ON FUNCTION aq.consume_events(bigint,text,integer,boolean,text),
    aq.ack_events(bigint,text,uuid[]) FROM PUBLIC;
COMMIT;
