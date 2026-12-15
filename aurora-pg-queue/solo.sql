-- Optional 1-message paths. The same tables, indexes, quotas, receipts and
-- storage policies as the regular APIs. No producer or consumer arrays.
BEGIN;

-- Use a fixed shape on the hot UTC-hour path. The old functions retain
-- responsibility for sparse hours, non-TTL jobs and conflict validation.
CREATE OR REPLACE FUNCTION aq.solo_put(
    p_lane bigint,p_id uuid,p_payload text,p_ttl interval
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET plan_cache_mode=force_generic_plan AS $$
DECLARE
    cold boolean := aq._publish_cold(p_lane);
    expiry timestamptz := statement_timestamp()+p_ttl;
BEGIN
    IF p_lane IS NULL OR p_id IS NULL OR p_payload IS NULL OR p_ttl IS NULL OR NOT isfinite(p_ttl)
       OR expiry<=statement_timestamp()
       OR NOT EXISTS (SELECT FROM aq.ttl_hour WHERE starts_at=date_trunc('hour',expiry,'UTC')) THEN
        RETURN aq.enqueue_once(p_lane,p_id,p_payload,p_ttl);
    END IF;
    INSERT INTO aq.once_job(hibernated,event_id,lane_id,payload_hash,expires_at,hourly)
    VALUES(cold,p_id,p_lane,sha256(convert_to(p_payload,'UTF8')),expiry,true)
    ON CONFLICT(event_id) DO NOTHING;
    IF NOT FOUND THEN
        IF NOT EXISTS (SELECT FROM aq.once_job j WHERE j.event_id=p_id AND j.lane_id=p_lane
                       AND j.payload_hash=sha256(convert_to(p_payload,'UTF8'))) THEN
            RAISE EXCEPTION 'event ID reused with a different lane or payload' USING ERRCODE='22023';
        END IF;
        RETURN false;
    END IF;
    INSERT INTO aq.ttl_payload(expires_at,id,is_block,payload) VALUES(expiry,p_id,false,p_payload);
    RETURN true;
END
$$;

CREATE OR REPLACE FUNCTION aq.solo_send_at(
    p_lane bigint,p_id uuid,p_body bytea,p_at timestamptz,p_ttl interval
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET plan_cache_mode=force_generic_plan SET TimeZone='UTC' AS $$
DECLARE
    cold boolean := aq._publish_cold(p_lane);
    expiry timestamptz := p_at+p_ttl;
    bid uuid := gen_random_uuid();
BEGIN
    IF p_lane IS NULL OR p_id IS NULL OR p_body IS NULL OR p_at IS NULL OR NOT isfinite(p_at)
       OR NOT isfinite(p_ttl) OR expiry<=p_at THEN
        RAISE EXCEPTION 'expected lane, UUID, body, finite time and optional positive TTL' USING ERRCODE='22023';
    END IF;
    INSERT INTO aq.buffered_event(event_id,lane_id,payload_hash,block_id,request_pos,scheduled_at)
    VALUES(p_id,p_lane,sha256(p_body),bid,1,p_at) ON CONFLICT(event_id) DO NOTHING;
    IF NOT FOUND THEN
        IF NOT EXISTS (SELECT FROM aq.buffered_event e WHERE e.event_id=p_id AND e.lane_id=p_lane
                       AND e.scheduled_at=p_at AND e.payload_hash=sha256(p_body)) THEN
            RAISE EXCEPTION 'UUID reused for another schedule, lane or payload' USING ERRCODE='22023';
        END IF;
        RETURN false;
    END IF;
    INSERT INTO aq.once_block(hibernated,block_id,lane_id,item_count,buffered,expires_at,scheduled_at,schedule_shard)
    VALUES(cold,bid,p_lane,1,true,expiry,p_at,get_byte(sha256(uuid_send(bid)),0) & 15);
    LOCK TABLE ONLY aq.schedule_payload IN ROW EXCLUSIVE MODE;
    IF NOT EXISTS (SELECT FROM aq.schedule_hour WHERE starts_at=date_trunc('hour',p_at)) THEN
        PERFORM aq.prepare_schedule_hours(p_at,1);
    END IF;
    INSERT INTO aq.schedule_payload(scheduled_at,block_id,bodies)
    VALUES(p_at,bid,ARRAY[uuid_send(p_id)||p_body]);
    RETURN true;
END
$$;

-- Only callable from the restricted API functions below. The caller owns
-- the candidate lock. NULL means denied. This does not cache job receipts.
CREATE OR REPLACE FUNCTION aq._solo_admit(p_lane bigint,p_due timestamptz,p_expiry timestamptz)
RETURNS timestamptz LANGUAGE plpgsql AS $$
DECLARE
    s record;
    t timestamptz;
    keys text[];
    wanted integer := 1;
    granted_count integer;
    reset_at timestamptz;
    lo timestamptz;
    hi timestamptz;
    reserved boolean;
BEGIN
    SELECT r.ctid AS pos,r.remaining,r.block_size,r.valid_from,r.valid_until,r.retry_at,r.quota_keys
    INTO s FROM ONLY aq.lane_reserve r WHERE r.lane_id=p_lane FOR NO KEY UPDATE;
    reserved := FOUND;
    IF reserved THEN
        t := clock_timestamp();
        IF p_expiry<=t OR p_due>t THEN RETURN NULL; END IF;
        IF cardinality(s.quota_keys)=0 THEN RETURN t; END IF;
        IF s.remaining>0 AND t>=s.valid_from AND t<s.valid_until THEN
            UPDATE ONLY aq.lane_reserve r SET remaining=s.remaining-1 WHERE r.ctid=s.pos;
            IF NOT FOUND THEN RAISE serialization_failure; END IF;
            RETURN t;
        END IF;
        IF t<s.retry_at THEN
            IF s.remaining>0 AND t>=s.valid_until THEN
                UPDATE ONLY aq.lane_reserve r SET remaining=0 WHERE r.ctid=s.pos;
            END IF;
            RETURN NULL;
        END IF;
        keys := s.quota_keys;
        wanted := s.block_size;
    ELSE
        SELECT l.quota_keys INTO STRICT keys FROM aq.lane l WHERE l.lane_id=p_lane FOR KEY SHARE OF l;
    END IF;
    IF cardinality(keys)>0 THEN PERFORM aq.lock_quota_keys(keys); END IF;
    -- The candidate or its window can expire while waiting for quota locks.
    t := clock_timestamp();
    IF p_expiry<=t OR p_due>t THEN RETURN NULL; END IF;
    IF cardinality(keys)=0 THEN RETURN t; END IF;
    SELECT q.granted,q.retry_at INTO STRICT granted_count,reset_at
    FROM aq._take_locked_quota_at(keys,wanted,t) q;
    IF granted_count=0 THEN
        IF reserved THEN
            UPDATE ONLY aq.lane_reserve r SET remaining=0,valid_from=NULL,valid_until=NULL,
                retry_at=reset_at WHERE r.ctid=s.pos;
        END IF;
        RETURN NULL;
    END IF;
    IF reserved AND (wanted>1 OR s.retry_at IS NOT NULL OR s.remaining>0) THEN
        IF granted_count>1 THEN
            SELECT max(q.window_start),min(q.window_start+make_interval(secs=>q.window_seconds))
            INTO lo,hi FROM aq.quota q WHERE q.quota_key=ANY(keys);
        END IF;
        UPDATE ONLY aq.lane_reserve r SET remaining=granted_count-1,valid_from=lo,valid_until=hi,
            retry_at=reset_at WHERE r.ctid=s.pos;
        IF NOT FOUND THEN RAISE serialization_failure; END IF;
    END IF;
    RETURN t;
END
$$;

CREATE OR REPLACE FUNCTION aq.solo_turn(
    p_lane bigint,p_previous uuid,p_receipt uuid,p_timeout interval
) RETURNS TABLE(acknowledged boolean,event_id uuid,receipt uuid,payload text,
                expires_at timestamptz,ack_due_at timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET plan_cache_mode=force_generic_plan AS $$
DECLARE
    pos tid;
    issued timestamptz;
BEGIN
    IF p_lane IS NULL OR (p_previous IS NULL)<>(p_receipt IS NULL) OR p_timeout IS NULL
        OR NOT isfinite(p_timeout) OR statement_timestamp()+p_timeout<=statement_timestamp() THEN
        RAISE EXCEPTION 'invalid lane, ticket or timeout' USING ERRCODE='22023';
    END IF;
    acknowledged := false;
    IF p_previous IS NOT NULL THEN
        UPDATE aq.once_job j SET acked_at=clock_timestamp(),payload=NULL
        WHERE j.event_id=p_previous AND j.receipt=p_receipt AND j.lane_id=p_lane
          AND j.failed_at IS NULL AND j.acked_at IS NULL;
        IF NOT FOUND THEN
            acknowledged := EXISTS (SELECT FROM aq.once_job j WHERE j.event_id=p_previous
                AND j.receipt=p_receipt AND j.lane_id=p_lane AND j.acked_at IS NOT NULL);
            RETURN NEXT; RETURN;
        END IF;
        acknowledged := true;
    END IF;
    issued := clock_timestamp();
    SELECT j.ctid,j.expires_at INTO pos,expires_at FROM ONLY aq.once_job j
    WHERE NOT j.hibernated AND j.lane_id=p_lane AND j.receipt IS NULL
      AND coalesce(j.expires_at,'infinity'::timestamptz)>issued
    ORDER BY coalesce(j.expires_at,'infinity'::timestamptz),j.created_at,j.event_id
    LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
    IF NOT FOUND THEN RETURN NEXT; RETURN; END IF;
    issued := aq._solo_admit(p_lane,NULL,expires_at);
    IF issued IS NULL THEN expires_at:=NULL; RETURN NEXT; RETURN; END IF;
    ack_due_at := issued+p_timeout;
    IF ack_due_at<=issued THEN RAISE invalid_parameter_value; END IF;
    receipt := gen_random_uuid();
    UPDATE ONLY aq.once_job j SET issued_at=issued,receipt=solo_turn.receipt,ack_due_at=solo_turn.ack_due_at
    WHERE j.ctid=pos AND j.receipt IS NULL
    RETURNING j.event_id,CASE WHEN j.hourly THEN coalesce(
        (SELECT d.payload FROM aq.ttl_payload d WHERE d.expires_at=solo_turn.expires_at
          AND d.id=j.event_id AND NOT d.is_block),aq._missing_body())
        ELSE j.payload END INTO STRICT event_id,payload;
    RETURN NEXT;
END
$$;

-- Exactly one buffered UUID per call, including when the producer used a
-- multi-item block. Other modes use the original worker functions.
CREATE OR REPLACE FUNCTION aq.solo_scheduled(
    p_lane bigint,p_previous uuid,p_first integer,p_receipt uuid,p_timeout interval
) RETURNS TABLE(acknowledged boolean,block_id uuid,first_offset integer,receipt uuid,item_count integer,
                data bytea,expires_at timestamptz,ack_due_at timestamptz,scheduled_at timestamptz,shard integer)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET plan_cache_mode=force_generic_plan AS $$
DECLARE
    pos tid;
    issued timestamptz;
    candidate_expiry timestamptz;
    due timestamptz;
    remove_archive boolean;
BEGIN
    IF p_lane IS NULL OR num_nonnulls(p_previous,p_first,p_receipt) NOT IN (0,3) OR p_timeout IS NULL
        OR NOT isfinite(p_timeout) OR statement_timestamp()+p_timeout<=statement_timestamp() THEN
        RAISE EXCEPTION 'invalid lane, ticket or timeout' USING ERRCODE='22023';
    END IF;
    acknowledged := false;
    IF p_previous IS NOT NULL THEN
        UPDATE aq.block_issue i SET closed=true,acked=B'1'
        FROM aq.once_block b WHERE i.block_id=p_previous AND i.first_offset=p_first
          AND i.receipt=p_receipt AND i.item_count=1 AND NOT i.closed AND i.failures=0
          AND b.block_id=p_previous AND b.lane_id=p_lane AND b.buffered AND b.scheduled_at IS NOT NULL;
        IF NOT FOUND THEN RETURN NEXT; RETURN; END IF;
        UPDATE aq.once_block b SET ack_count=b.ack_count+1 WHERE b.block_id=p_previous
        RETURNING b.trimmed AND b.ack_count=b.next_offset INTO STRICT remove_archive;
        IF remove_archive THEN DELETE FROM aq.block_body a WHERE a.block_id=p_previous; END IF;
        acknowledged := true;
    END IF;
    SELECT s.ctid,s.scheduled_at,s.expires_at INTO pos,due,candidate_expiry
    FROM ONLY aq.once_block s
    WHERE NOT s.hibernated AND s.lane_id=p_lane AND s.buffered AND NOT s.schedule_expired AND NOT s.trimmed
      AND s.next_offset<s.item_count AND s.scheduled_at<=statement_timestamp()
      AND (s.expires_at IS NULL OR s.expires_at>statement_timestamp())
    ORDER BY s.scheduled_at,s.block_id LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
    IF NOT FOUND THEN RETURN NEXT; RETURN; END IF;
    issued := aq._solo_admit(p_lane,due,candidate_expiry);
    IF issued IS NULL THEN RETURN NEXT; RETURN; END IF;
    scheduled_at := due;
    expires_at := candidate_expiry;
    ack_due_at := issued+p_timeout;
    IF ack_due_at<=issued THEN RAISE invalid_parameter_value; END IF;
    receipt := gen_random_uuid();
    item_count := 1;
    UPDATE ONLY aq.once_block s SET next_offset=s.next_offset+1 WHERE s.ctid=pos
    RETURNING s.block_id,s.next_offset-1,s.schedule_shard INTO STRICT block_id,first_offset,shard;
    INSERT INTO aq.block_issue(block_id,first_offset,item_count,receipt,issued_at,ack_due_at,acked)
    VALUES(block_id,first_offset,1,receipt,issued,ack_due_at,B'0');
    SELECT d.bodies[first_offset+1]
    INTO STRICT data FROM aq.schedule_payload d WHERE d.scheduled_at=due AND d.block_id=solo_scheduled.block_id;
    RETURN NEXT;
END
$$;

-- A lane may still own unspent permits when the global quota shows full.
-- Never sleep through a due job solely because of that global counter.
CREATE OR REPLACE FUNCTION aq.solo_wait_ms(p_lane bigint,p_cap_ms integer DEFAULT 200)
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    t timestamptz := clock_timestamp();
    due timestamptz;
BEGIN
    IF p_lane IS NULL OR p_cap_ms IS NULL OR p_cap_ms NOT BETWEEN 1 AND 1000 THEN
        RAISE invalid_parameter_value;
    END IF;
    IF EXISTS (SELECT FROM aq.lane_reserve r WHERE r.lane_id=p_lane AND r.remaining>0
               AND r.valid_from<=t AND t<r.valid_until) THEN
        SELECT b.scheduled_at INTO due FROM aq.once_block b
        WHERE NOT b.hibernated AND b.lane_id=p_lane AND b.buffered AND b.scheduled_at IS NOT NULL
          AND NOT b.schedule_expired AND NOT b.trimmed AND b.next_offset<b.item_count
          AND (b.expires_at IS NULL OR b.expires_at>t)
        ORDER BY b.scheduled_at,b.block_id LIMIT 1;
        IF NOT FOUND THEN RETURN p_cap_ms; END IF;
        RETURN least(p_cap_ms,greatest(0,ceil(extract(epoch FROM (due-clock_timestamp()))*1000)))::integer;
    END IF;
    RETURN aq.schedule_wait_ms(p_lane,true,NULL,p_cap_ms);
END
$$;

REVOKE ALL ON FUNCTION aq._solo_admit(bigint,timestamptz,timestamptz),
    aq.solo_wait_ms(bigint,integer),
    aq.solo_put(bigint,uuid,text,interval),
    aq.solo_send_at(bigint,uuid,bytea,timestamptz,interval),
    aq.solo_turn(bigint,uuid,uuid,interval),
    aq.solo_scheduled(bigint,uuid,integer,uuid,interval) FROM PUBLIC;
COMMIT;
