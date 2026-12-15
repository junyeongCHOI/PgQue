BEGIN;
CREATE OR REPLACE FUNCTION aq.s1_put(
    p_lane bigint,p_id uuid,p_payload bytea,p_at timestamptz DEFAULT NULL,p_ttl interval DEFAULT NULL
) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET plan_cache_mode=force_generic_plan AS $$
DECLARE
    start_at timestamptz := coalesce(p_at,statement_timestamp());
    expiry timestamptz := ((start_at AT TIME ZONE 'UTC')+p_ttl) AT TIME ZONE 'UTC';
    bucket timestamptz := 'infinity';
    id_bytes bytea := uuid_send(p_id);
    n integer := get_byte(sha256(id_bytes),0) & 15;
    sig bytea := sha256(p_payload);
    id_ms bigint := CASE WHEN get_byte(id_bytes,6)>>4=7 AND get_byte(id_bytes,8)>>6=2 THEN
        (get_byte(id_bytes,0)::bigint<<40) | (get_byte(id_bytes,1)::bigint<<32)
        | (get_byte(id_bytes,2)::bigint<<24) | (get_byte(id_bytes,3)::bigint<<16)
        | (get_byte(id_bytes,4)::bigint<<8) | get_byte(id_bytes,5)::bigint ELSE -1 END;
    id_hour timestamptz;
    old aq.s1_history%ROWTYPE;
    lower_ms bigint;
    won boolean;
BEGIN
    IF p_lane IS NULL OR p_id IS NULL OR p_payload IS NULL OR NOT isfinite(p_at)
       OR NOT isfinite(p_ttl) OR NOT isfinite(expiry) OR expiry<=start_at THEN
        RAISE EXCEPTION 'expected lane, ID, bytes, optional finite time and positive TTL' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 's1_put requires READ COMMITTED' USING ERRCODE='0A000';
    END IF;
    IF expiry<statement_timestamp() THEN
        LOCK TABLE ONLY aq.s1_body IN ROW EXCLUSIVE MODE;
    END IF;
    -- Pick the expiry partition and serialize concurrent publishers on
    -- the active UUID in one executor call. Only sparse schedules need DDL.
    INSERT INTO aq.s1_job(shard,lane_id,event_id,scheduled_at,expires_at,slot,signature,hibernated)
    SELECT n,p_lane,p_id,p_at,expiry,coalesce(
        (SELECT expiry FROM aq.s1_hour h WHERE h.starts_at=date_trunc('hour',expiry,'UTC')),
        'infinity'::timestamptz),sig,CASE WHEN l.hibernate THEN aq._still_cold(l.quota_keys) ELSE false END
    FROM aq.lane l WHERE l.lane_id=p_lane AND l.accepting FOR KEY SHARE OF l
    ON CONFLICT(event_id) DO NOTHING RETURNING slot INTO bucket;
    won:=FOUND;
    IF won THEN
        IF bucket='infinity' AND p_at IS NOT NULL AND expiry>=statement_timestamp() THEN
            PERFORM aq.prepare_s1_hours(expiry,1);
            bucket:=expiry;
            UPDATE aq.s1_job SET slot=bucket WHERE event_id=p_id;
        END IF;
        -- Publication observed a locked lane before choosing the index.
        -- This second statement MUST have a fresh snapshot after the active
        -- UUID lock. The bounds and insertion share the same snapshot.
        IF id_ms>=0 THEN
            INSERT INTO aq.s1_body(slot,event_id,payload)
            SELECT bucket,p_id,p_payload FROM aq.s1_floor f
            WHERE f.singleton AND f.first_v7_ms<=id_ms AND (f.max_v7 IS NULL OR p_id>f.max_v7);
            IF FOUND THEN RETURN true; END IF;
        END IF;
    END IF;
    IF NOT won THEN
        PERFORM aq._check_group_publish(p_lane);
        IF NOT EXISTS (SELECT FROM aq.lane WHERE lane_id=p_lane) THEN
            RAISE foreign_key_violation USING MESSAGE='missing queue lane';
        END IF;
    END IF;
    -- Random UUIDs, older v7 keys and actual conflicts take the exact path.
    -- All three sources must be read in the same snapshot during compaction.
    id_hour:=CASE WHEN id_ms<0 THEN '-infinity'::timestamptz
                  ELSE to_timestamp((id_ms/3600000)*3600) END;
    SELECT j.event_id,j.receipt,j.scheduled_at,j.lane_id,NULL::date,j.signature
    INTO old FROM aq.s1_job j WHERE NOT won AND j.event_id=p_id
    UNION ALL
    SELECT r.event_id,r.receipt,r.scheduled_at,r.lane_id,NULL::date,r.signature
    FROM aq.s1_recent r WHERE r.event_id=p_id AND r.closed_hour>=id_hour
    UNION ALL
    SELECT h.* FROM aq.s1_history h WHERE h.event_id=p_id AND h.closed_day>=(id_hour AT TIME ZONE 'UTC')::date
    LIMIT 1;
    IF won AND old.event_id IS NOT NULL THEN
        DELETE FROM aq.s1_job j WHERE j.event_id=p_id;
    ELSIF won AND id_ms>=0 THEN
        -- DROP may have advanced the floor while this session was blocked.
        SELECT first_v7_ms INTO STRICT lower_ms FROM aq.s1_floor WHERE singleton;
        IF id_ms<lower_ms THEN
            RAISE EXCEPTION 'UUIDv7 precedes retired history' USING ERRCODE='22023';
        END IF;
    END IF;
    IF NOT won OR old.event_id IS NOT NULL THEN
        IF old.event_id IS NULL OR old.lane_id<>p_lane OR old.signature<>sig
           OR old.scheduled_at IS DISTINCT FROM p_at THEN
            RAISE EXCEPTION 'event ID reused with different lane, payload or schedule' USING ERRCODE='22023';
        END IF;
        RETURN false;
    END IF;
    INSERT INTO aq.s1_body(slot,event_id,payload) VALUES(bucket,p_id,p_payload);
    RETURN true;
END
$$;

CREATE OR REPLACE FUNCTION aq.s1_ack(p_id uuid,p_receipt uuid) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET plan_cache_mode=force_generic_plan AS $$
BEGIN
    UPDATE aq.s1_job j SET acked_at=clock_timestamp(),archived=NULL
    WHERE j.event_id=p_id AND j.receipt=p_receipt AND j.acked_at IS NULL AND j.failed_at IS NULL;
    IF FOUND THEN RETURN true; END IF;
    RETURN EXISTS(SELECT FROM aq.s1_job j WHERE j.event_id=p_id
        AND j.receipt=p_receipt AND j.acked_at IS NOT NULL
        UNION ALL SELECT FROM aq.s1_recent r WHERE r.event_id=p_id AND r.receipt=p_receipt
        UNION ALL SELECT FROM aq.s1_history h WHERE h.event_id=p_id AND h.receipt=p_receipt);
END
$$;
CREATE OR REPLACE FUNCTION aq.s1_fail(p_id uuid,p_receipt uuid,p_error text) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET plan_cache_mode=force_generic_plan AS $$
BEGIN
    IF p_error IS NULL OR btrim(p_error)='' THEN
        RAISE EXCEPTION 'expected failure reason' USING ERRCODE='22023';
    END IF;
    UPDATE aq.s1_job j SET failed_at=clock_timestamp(),error_text=p_error
    WHERE j.event_id=p_id AND j.receipt=p_receipt AND j.acked_at IS NULL AND j.failed_at IS NULL;
    IF FOUND THEN RETURN true; END IF;
    RETURN EXISTS(SELECT FROM aq.s1_job j WHERE j.event_id=p_id
        AND j.receipt=p_receipt AND j.failed_at IS NOT NULL AND j.error_text=p_error);
END
$$;
CREATE OR REPLACE FUNCTION aq.s1_turn(
    p_lane bigint,p_shard integer,p_scheduled boolean,p_previous uuid DEFAULT NULL,p_receipt uuid DEFAULT NULL,
    p_timeout interval DEFAULT interval '15 minutes',p_hint tid DEFAULT NULL
) RETURNS TABLE(acknowledged boolean,event_id uuid,receipt uuid,payload bytea,scheduled_at timestamptz,
    expires_at timestamptz,ack_due_at timestamptz,hint tid)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET plan_cache_mode=force_generic_plan AS $$
DECLARE
    lo timestamptz;
    hi timestamptz;
    pos tid;
    selected_id uuid;
    due timestamptz;
    until_at timestamptz;
    admitted timestamptz;
    granted integer;
    bucket timestamptz;
BEGIN
    IF p_lane IS NULL OR p_shard IS NULL OR p_shard NOT BETWEEN 0 AND 15 OR p_scheduled IS NULL
       OR (p_previous IS NULL)<>(p_receipt IS NULL) OR p_timeout IS NULL OR NOT isfinite(p_timeout)
       OR statement_timestamp()+p_timeout<=statement_timestamp() THEN
        RAISE EXCEPTION 'invalid lane, shard, mode, ticket or timeout' USING ERRCODE='22023';
    END IF;
    acknowledged:=false;
    IF p_previous IS NOT NULL THEN
        IF p_hint IS NOT NULL THEN
            UPDATE aq.s1_job j SET acked_at=clock_timestamp(),archived=NULL
            WHERE j.ctid=p_hint AND j.event_id=p_previous AND j.receipt=p_receipt
              AND j.lane_id=p_lane AND (j.scheduled_at IS NOT NULL)=p_scheduled
              AND j.acked_at IS NULL AND j.failed_at IS NULL;
            acknowledged:=FOUND;
        END IF;
        IF NOT acknowledged THEN
            UPDATE aq.s1_job j SET acked_at=clock_timestamp(),archived=NULL
            WHERE j.event_id=p_previous AND j.receipt=p_receipt
              AND j.lane_id=p_lane AND (j.scheduled_at IS NOT NULL)=p_scheduled
              AND j.acked_at IS NULL AND j.failed_at IS NULL;
            IF NOT FOUND THEN
                acknowledged:=EXISTS(SELECT FROM aq.s1_job j WHERE j.event_id=p_previous AND j.receipt=p_receipt AND j.lane_id=p_lane
                    AND (j.scheduled_at IS NOT NULL)=p_scheduled AND j.acked_at IS NOT NULL
                    UNION ALL SELECT FROM aq.s1_recent r WHERE r.event_id=p_previous AND r.receipt=p_receipt
                    AND r.lane_id=p_lane AND (r.scheduled_at IS NOT NULL)=p_scheduled
                    UNION ALL SELECT FROM aq.s1_history h WHERE h.event_id=p_previous AND h.receipt=p_receipt
                    AND h.lane_id=p_lane AND (h.scheduled_at IS NOT NULL)=p_scheduled);
                RETURN NEXT; RETURN;
            END IF;
            acknowledged:=true;
        END IF;
    END IF;
    IF p_scheduled THEN
        SELECT j.ctid,j.scheduled_at,j.expires_at,j.event_id,j.slot
        INTO pos,due,until_at,selected_id,bucket FROM ONLY aq.s1_job j
        WHERE NOT j.hibernated AND j.shard=p_shard AND j.lane_id=p_lane AND j.scheduled_at IS NOT NULL
          AND j.receipt IS NULL AND NOT j.trimmed AND NOT j.expired
          AND j.scheduled_at<=statement_timestamp()
          AND (j.expires_at IS NULL OR j.expires_at>statement_timestamp())
        ORDER BY j.scheduled_at LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
    ELSE
        SELECT j.ctid,j.created_at,j.expires_at,j.event_id,j.slot
        INTO pos,due,until_at,selected_id,bucket FROM ONLY aq.s1_job j
        WHERE NOT j.hibernated AND j.shard=p_shard AND j.lane_id=p_lane AND j.scheduled_at IS NULL
          AND j.receipt IS NULL AND NOT j.trimmed AND NOT j.expired
          AND j.created_at<=statement_timestamp()
          AND coalesce(j.expires_at,'infinity'::timestamptz)>statement_timestamp()
        ORDER BY coalesce(j.expires_at,'infinity'::timestamptz),j.created_at
        LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
    END IF;
    IF NOT FOUND THEN RETURN NEXT; RETURN; END IF;
    -- Spend exactly one already-paid permit with one UPDATE. The row lock
    -- can outlast either the quota window or the TTL, so sample the clock
    -- *after* the update and reverse the debit on the locked row if stale.
    UPDATE ONLY aq.scale_credit c SET remaining=c.remaining-1
    WHERE c.lane_id=p_lane AND c.shard=p_shard AND c.remaining>0
      AND c.valid_from<=statement_timestamp() AND c.valid_until>statement_timestamp()
    RETURNING c.valid_from,c.valid_until,clock_timestamp() INTO lo,hi,admitted;
    IF FOUND AND (admitted<lo OR admitted>=hi OR admitted<due OR admitted>=until_at) THEN
        UPDATE ONLY aq.scale_credit c SET remaining=c.remaining+1
        WHERE c.lane_id=p_lane AND c.shard=p_shard;
        IF admitted<due OR admitted>=until_at THEN RETURN NEXT; RETURN; END IF;
        admitted:=NULL;
    END IF;
    IF admitted IS NULL THEN
        SELECT a.granted,a.admitted_at INTO STRICT granted,admitted
        FROM aq._scale_take(p_lane,p_shard,1,due,until_at) a;
        IF granted=0 THEN RETURN NEXT; RETURN; END IF;
    END IF;
    receipt:=gen_random_uuid();
    ack_due_at:=admitted+p_timeout;
    IF ack_due_at<=admitted THEN RAISE invalid_parameter_value; END IF;
    UPDATE aq.s1_job j SET issued_at=admitted,receipt=s1_turn.receipt,ack_due_at=s1_turn.ack_due_at
    FROM aq.s1_body b
    WHERE j.shard=p_shard AND j.ctid=pos AND j.receipt IS NULL
      AND b.slot=bucket AND b.event_id=selected_id
    RETURNING j.event_id,b.payload,j.scheduled_at,j.expires_at,j.ctid
    INTO STRICT event_id,payload,scheduled_at,expires_at,hint;
    RETURN NEXT;
END
$$;
REVOKE ALL ON FUNCTION aq.s1_put(bigint,uuid,bytea,timestamptz,interval),aq.s1_ack(uuid,uuid),
 aq.s1_fail(uuid,uuid,text),aq.s1_turn(bigint,integer,boolean,uuid,uuid,interval,tid) FROM PUBLIC;
COMMIT;
