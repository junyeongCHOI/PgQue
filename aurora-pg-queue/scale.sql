-- Queue state stays in the original tables. Each index covers only pending
-- rows. The original global UUID constraints and old workers remain valid.
BEGIN;
CREATE OR REPLACE FUNCTION aq.shard_for(id uuid) RETURNS integer
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT pg_catalog.get_byte(pg_catalog.sha256(pg_catalog.uuid_send(id)),0) & 15
$$;
CREATE INDEX IF NOT EXISTS scale_ready ON aq.once_job
    (lane_id,aq.shard_for(event_id),coalesce(expires_at,'infinity'::timestamptz),created_at,event_id)
    WHERE receipt IS NULL AND NOT hibernated;
CREATE INDEX IF NOT EXISTS scale_block_ready ON aq.once_block
    (lane_id,buffered,aq.shard_for(block_id),coalesce(expires_at,'infinity'::timestamptz),created_at,block_id)
    WHERE scheduled_at IS NULL AND next_offset<item_count AND NOT hibernated;

-- A physical address is an optional short-lived accelerator, never an identity.
-- Always compare both UUIDs. A moved/archived tuple falls back to its PK.
CREATE OR REPLACE FUNCTION aq.scale_turn(
    p_lane bigint,p_shard integer,p_previous uuid,p_receipt uuid,p_timeout interval,p_hint tid DEFAULT NULL
) RETURNS TABLE(acknowledged boolean,event_id uuid,receipt uuid,payload text,
                expires_at timestamptz,ack_due_at timestamptz,hint tid)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET plan_cache_mode=force_generic_plan AS $$
DECLARE
    pos tid;
    created timestamptz;
    issued timestamptz;
    n integer;
BEGIN
    IF p_lane IS NULL OR p_shard IS NULL OR p_shard NOT BETWEEN 0 AND 15
        OR (p_previous IS NULL)<>(p_receipt IS NULL) OR p_timeout IS NULL
        OR NOT isfinite(p_timeout) OR statement_timestamp()+p_timeout<=statement_timestamp() THEN
        RAISE EXCEPTION 'invalid lane, shard, ticket or timeout' USING ERRCODE='22023';
    END IF;
    acknowledged := false;
    IF p_previous IS NOT NULL THEN
        IF p_hint IS NOT NULL THEN
            UPDATE ONLY aq.once_job j SET acked_at=clock_timestamp(),payload=NULL
            WHERE j.ctid=p_hint AND j.event_id=p_previous AND j.receipt=p_receipt
              AND j.lane_id=p_lane AND j.failed_at IS NULL AND j.acked_at IS NULL;
            acknowledged := FOUND;
        END IF;
        IF NOT acknowledged THEN
            UPDATE ONLY aq.once_job j SET acked_at=clock_timestamp(),payload=NULL
            WHERE j.event_id=p_previous AND j.receipt=p_receipt AND j.lane_id=p_lane
              AND j.failed_at IS NULL AND j.acked_at IS NULL;
            IF NOT FOUND THEN
                acknowledged := EXISTS (SELECT FROM aq.once_job j WHERE j.event_id=p_previous
                    AND j.receipt=p_receipt AND j.lane_id=p_lane AND j.acked_at IS NOT NULL);
                RETURN NEXT; RETURN;
            END IF;
            acknowledged := true;
        END IF;
    END IF;
    issued := clock_timestamp();
    SELECT j.ctid,j.expires_at,j.created_at INTO pos,expires_at,created FROM ONLY aq.once_job j
    WHERE NOT j.hibernated AND j.lane_id=p_lane AND aq.shard_for(j.event_id)=p_shard AND j.receipt IS NULL
      AND NOT j.trimmed AND j.created_at<=issued
      AND coalesce(j.expires_at,'infinity'::timestamptz)>issued
    ORDER BY coalesce(j.expires_at,'infinity'::timestamptz),j.created_at,j.event_id
    LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
    IF NOT FOUND THEN RETURN NEXT; RETURN; END IF;
    SELECT a.granted,a.admitted_at INTO STRICT n,issued
    FROM aq._scale_take(p_lane,p_shard,1,created,expires_at) a;
    IF n=0 THEN expires_at:=NULL; RETURN NEXT; RETURN; END IF;
    ack_due_at := issued+p_timeout;
    IF ack_due_at<=issued THEN RAISE invalid_parameter_value; END IF;
    receipt := gen_random_uuid();
    UPDATE ONLY aq.once_job j SET issued_at=issued,receipt=scale_turn.receipt,ack_due_at=scale_turn.ack_due_at
    WHERE j.ctid=pos AND j.receipt IS NULL
    RETURNING j.event_id,CASE WHEN j.hourly THEN coalesce(
        (SELECT d.payload FROM aq.ttl_payload d WHERE d.expires_at=scale_turn.expires_at
          AND d.id=j.event_id AND NOT d.is_block),aq._missing_body())
        ELSE j.payload END,j.ctid INTO STRICT event_id,payload,hint;
    RETURN NEXT;
END
$$;

-- One block range per call. A previous receipt may belong to another shard
-- of this lane so a worker can rotate shards without an extra ACK round trip.
CREATE OR REPLACE FUNCTION aq.scale_block_turn(
    p_lane bigint,p_shard integer,p_previous uuid,p_first integer,p_receipt uuid,
    p_limit integer,p_timeout interval,p_buffered boolean,p_scheduled boolean
) RETURNS TABLE(acknowledged boolean,block_id uuid,first_offset integer,receipt uuid,item_count integer,
                data bytea,expires_at timestamptz,ack_due_at timestamptz,scheduled_at timestamptz,shard integer)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET plan_cache_mode=force_generic_plan AS $$
DECLARE
    b record;
    done record;
    remove_archive boolean;
    issued timestamptz;
    n integer;
BEGIN
    IF p_lane IS NULL OR p_shard IS NULL OR p_shard NOT BETWEEN 0 AND 15 OR p_limit IS NULL
        OR p_limit NOT BETWEEN 1 AND 1000 OR num_nonnulls(p_previous,p_first,p_receipt) NOT IN (0,3)
        OR p_timeout IS NULL OR NOT isfinite(p_timeout) OR statement_timestamp()+p_timeout<=statement_timestamp()
        OR p_buffered IS NULL OR p_scheduled IS NULL THEN
        RAISE EXCEPTION 'invalid lane, shard, limit, mode, ticket or timeout' USING ERRCODE='22023';
    END IF;
    acknowledged := false;
    IF p_previous IS NOT NULL THEN
        -- Keep both old per-item APIs valid. Only count bits that were not
        -- already ACKed. Explicit failure prevents a whole-range success.
        SELECT i.ctid AS pos,i.item_count AS len,i.item_count-bit_count(i.acked) AS added
        INTO done FROM ONLY aq.block_issue i JOIN aq.once_block j ON j.block_id=i.block_id
        WHERE i.block_id=p_previous AND i.first_offset=p_first AND i.receipt=p_receipt
          AND NOT i.closed AND i.failures=0 AND j.lane_id=p_lane AND j.buffered=p_buffered
          AND (j.scheduled_at IS NOT NULL)=p_scheduled
        FOR NO KEY UPDATE OF i;
        IF NOT FOUND THEN RETURN NEXT; RETURN; END IF;
        UPDATE ONLY aq.block_issue i SET closed=true,
            acked=CASE WHEN done.len=1 THEN B'1' ELSE repeat('1',done.len)::varbit END
        WHERE i.ctid=done.pos;
        IF NOT FOUND THEN RAISE serialization_failure; END IF;
        UPDATE aq.once_block j SET ack_count=j.ack_count+done.added WHERE j.block_id=p_previous
        RETURNING NOT j.hourly AND (j.scheduled_at IS NULL OR j.trimmed) AND j.ack_count=j.next_offset
          AND (j.trimmed OR j.next_offset=j.item_count) INTO STRICT remove_archive;
        IF remove_archive THEN DELETE FROM aq.block_body d WHERE d.block_id=p_previous; END IF;
        acknowledged := true;
    END IF;
    IF p_scheduled THEN
        SELECT s.ctid AS pos,s.block_id,s.item_count,s.next_offset,s.hourly,s.expires_at,s.scheduled_at,s.created_at
        INTO b FROM ONLY aq.once_block s
        WHERE NOT s.hibernated AND s.lane_id=p_lane AND s.buffered=p_buffered AND s.schedule_shard=p_shard
          AND NOT s.schedule_expired AND NOT s.trimmed AND s.next_offset<s.item_count
          AND s.scheduled_at<=statement_timestamp() AND (s.expires_at IS NULL OR s.expires_at>statement_timestamp())
        ORDER BY s.scheduled_at,s.block_id LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
    ELSE
        issued := clock_timestamp();
        SELECT s.ctid AS pos,s.block_id,s.item_count,s.next_offset,s.hourly,s.expires_at,s.scheduled_at,s.created_at
        INTO b FROM ONLY aq.once_block s
        WHERE NOT s.hibernated AND s.lane_id=p_lane AND s.buffered=p_buffered AND aq.shard_for(s.block_id)=p_shard
          AND s.scheduled_at IS NULL AND s.next_offset<s.item_count
          AND NOT s.trimmed AND s.created_at<=issued
          AND coalesce(s.expires_at,'infinity'::timestamptz)>issued
        ORDER BY coalesce(s.expires_at,'infinity'::timestamptz),s.created_at,s.block_id
        LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
    END IF;
    IF NOT FOUND THEN RETURN NEXT; RETURN; END IF;
    SELECT a.granted,a.admitted_at INTO STRICT n,issued FROM aq._scale_take(
        p_lane,p_shard,least(p_limit,b.item_count-b.next_offset),coalesce(b.scheduled_at,b.created_at),b.expires_at) a;
    IF n=0 THEN RETURN NEXT; RETURN; END IF;
    block_id := b.block_id;
    first_offset := b.next_offset;
    shard := p_shard;
    scheduled_at := b.scheduled_at;
    expires_at := b.expires_at;
    ack_due_at := issued+p_timeout;
    IF ack_due_at<=issued THEN RAISE invalid_parameter_value; END IF;
    receipt := gen_random_uuid();
    item_count := n;
    UPDATE ONLY aq.once_block s SET next_offset=s.next_offset+n WHERE s.ctid=b.pos;
    IF NOT FOUND THEN RAISE serialization_failure; END IF;
    INSERT INTO aq.block_issue(block_id,first_offset,item_count,receipt,issued_at,ack_due_at,acked)
    VALUES(block_id,first_offset,n,receipt,issued,ack_due_at,
        CASE WHEN n=1 THEN B'0' ELSE repeat('0',n)::varbit END);
    IF p_scheduled THEN
        SELECT array_send(CASE WHEN n=b.item_count THEN d.bodies ELSE d.bodies[first_offset+1:first_offset+n] END)
        INTO STRICT data FROM aq.schedule_payload d WHERE d.scheduled_at=b.scheduled_at AND d.block_id=b.block_id;
    ELSIF b.hourly THEN
        SELECT array_send(CASE WHEN n=b.item_count THEN d.bodies ELSE d.bodies[first_offset+1:first_offset+n] END)
        INTO STRICT data FROM aq.ttl_payload d WHERE d.expires_at=b.expires_at AND d.id=b.block_id AND d.is_block;
    ELSE
        SELECT array_send(CASE WHEN n=b.item_count THEN d.bodies ELSE d.bodies[first_offset+1:first_offset+n] END)
        INTO STRICT data FROM aq.block_body d WHERE d.block_id=b.block_id;
    END IF;
    RETURN NEXT;
END
$$;
REVOKE ALL ON FUNCTION aq.scale_turn(bigint,integer,uuid,uuid,interval,tid),
    aq.scale_block_turn(bigint,integer,uuid,integer,uuid,integer,interval,boolean,boolean) FROM PUBLIC;
COMMIT;
