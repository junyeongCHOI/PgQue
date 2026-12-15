-- Only policy edits take the group administration lock.
BEGIN;
SET LOCAL search_path=pg_catalog,pg_temp;
ALTER TABLE aq.lane ADD COLUMN IF NOT EXISTS accepting boolean NOT NULL DEFAULT true;
-- A successful S1 v7 write normally probes an empty index for vetoes.
CREATE INDEX IF NOT EXISTS lane_publish_veto ON aq.lane(lane_id) WHERE NOT accepting;
CREATE INDEX IF NOT EXISTS lane_groups_idx ON aq.lane USING gin(quota_keys);

CREATE OR REPLACE VIEW aq.group_info AS
SELECT quota_key AS group_key,group_state AS state,
       nullif(capacity,9223372036854775807::bigint) AS capacity,window_seconds,
       CASE WHEN window_start+make_interval(secs=>window_seconds)>statement_timestamp()
            THEN used ELSE 0::bigint END AS used,window_start,CASE WHEN capacity<9223372036854775807 AND group_hold_until>statement_timestamp()
                           THEN group_hold_until END AS hold_until
FROM aq.quota WHERE group_state IS NOT NULL;

CREATE OR REPLACE VIEW aq.group_members AS
SELECT l.lane_id,q.quota_key AS group_key FROM aq.lane l
JOIN aq.quota q ON l.quota_keys @> ARRAY[q.quota_key] AND q.group_state IS NOT NULL;

-- Compute the publish veto per lane, including direct owner inserts.
CREATE OR REPLACE FUNCTION aq._group_admin() RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'group management requires READ COMMITTED' USING ERRCODE='0A000';
    END IF;
    PERFORM pg_advisory_xact_lock(1634828657,7);
END
$$;

CREATE OR REPLACE FUNCTION aq._group_lane() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM aq._group_admin();
    NEW.accepting:=NOT EXISTS (SELECT FROM aq.quota q WHERE q.quota_key=ANY(NEW.quota_keys)
                          AND q.group_state IN ('STOPPED','CANCELLED','DRAINING'));
    RETURN NEW;
END
$$;
CREATE OR REPLACE TRIGGER group_lane_insert BEFORE INSERT ON aq.lane
FOR EACH ROW WHEN (cardinality(NEW.quota_keys)>0 OR NOT NEW.accepting)
EXECUTE FUNCTION aq._group_lane();
CREATE OR REPLACE TRIGGER group_lane_policy BEFORE UPDATE OF quota_keys ON aq.lane
FOR EACH ROW EXECUTE FUNCTION aq._group_lane();

CREATE OR REPLACE FUNCTION aq._check_group_publish(p_lane bigint) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE ok boolean;
BEGIN
    SELECT l.accepting INTO ok FROM aq.lane l WHERE l.lane_id=p_lane FOR KEY SHARE;
    IF NOT ok THEN
        RAISE EXCEPTION 'lane % is closed to publishing',p_lane USING ERRCODE='55000';
    END IF;
END
$$;

-- Lease APIs must not delay a grouped job until an obsolete quota boundary.
CREATE OR REPLACE FUNCTION aq._has_groups(p_lane bigint) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $$
    SELECT EXISTS(SELECT FROM aq.lane l JOIN aq.quota q ON q.quota_key=ANY(l.quota_keys)
        WHERE l.lane_id=p_lane AND (q.group_state IS NOT NULL OR EXISTS
            (SELECT FROM aq.lane peer JOIN aq.quota g ON g.quota_key=ANY(peer.quota_keys)
             WHERE peer.quota_keys @> ARRAY[q.quota_key] AND g.group_state IS NOT NULL)))
$$;

CREATE OR REPLACE FUNCTION aq._group_seconds(p_window interval,p_capacity bigint) RETURNS integer
LANGUAGE plpgsql IMMUTABLE SET search_path=pg_catalog,pg_temp AS $$
DECLARE n numeric:=extract(epoch FROM p_window);
BEGIN
    IF n IS NULL OR NOT isfinite(p_window) OR extract(year FROM p_window)<>0 OR extract(month FROM p_window)<>0
       OR n NOT BETWEEN 1 AND 2147483647 OR n<>trunc(n)
       OR p_capacity<=0 OR p_capacity=9223372036854775807 THEN
        RAISE EXCEPTION 'expected positive whole seconds and a positive capacity below 2^63-1 or NULL'
            USING ERRCODE='22023';
    END IF;
    RETURN n::integer;
END
$$;

CREATE OR REPLACE FUNCTION aq.create_group(p_key text,p_capacity bigint DEFAULT NULL,
    p_window interval DEFAULT interval '1 second') RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    seconds integer:=aq._group_seconds(p_window,p_capacity);
    cap bigint:=coalesce(p_capacity,9223372036854775807::bigint);
BEGIN
    IF p_key IS NULL OR octet_length(p_key)>256 OR p_key COLLATE "C" !~ '^(customer|channel|campaign):[^[:space:]]'
       OR p_key COLLATE "C" ~ '[[:cntrl:]]|[[:space:]]$' THEN
        RAISE EXCEPTION 'expected customer:id, channel:id or campaign:id, max 256 bytes' USING ERRCODE='22023';
    END IF;
    PERFORM aq._group_admin();
    -- Explicit, same-policy adoption of a legacy key preserves its charges.
    PERFORM aq.set_quota(p_key,seconds,cap);
    UPDATE aq.quota SET group_state='ACTIVE' WHERE quota_key=p_key AND group_state IS NULL;
END
$$;

-- Refund shared credits only while their original quota windows remain valid.
DO $view$
DECLARE ddl text:='CREATE OR REPLACE VIEW aq._group_balances AS
    SELECT lane_id,quota_keys,remaining,valid_from,valid_until FROM aq.scale_credit';
    routes text:='CREATE OR REPLACE VIEW aq._group_routes AS
        SELECT lane_id,quota_keys FROM aq.scale_credit WHERE shard=0';
BEGIN
    -- configure_scale provisions all 16 shards together. One representative
    -- per configured lane also covers an empty cache racing its first refill.
    CREATE INDEX IF NOT EXISTS scale_credit_groups ON aq.scale_credit USING gin(quota_keys) WHERE shard=0;
    IF to_regclass('aq.lane_reserve') IS NOT NULL THEN
        CREATE INDEX IF NOT EXISTS lane_reserve_groups ON aq.lane_reserve USING gin(quota_keys);
        routes:=routes||' UNION ALL SELECT lane_id,quota_keys FROM aq.lane_reserve';
        ddl:=ddl||' UNION ALL SELECT lane_id,quota_keys,remaining,valid_from,valid_until FROM aq.lane_reserve';
    END IF;
    EXECUTE ddl;
    EXECUTE routes;
END
$view$;

CREATE OR REPLACE FUNCTION aq._settle_groups(ids bigint[]) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE t timestamptz; peers bigint[]; refund_keys text[];
BEGIN
    IF coalesce(cardinality(ids),0)=0 THEN RETURN; END IF;
    -- The admin lock fences cache configuration and membership edits. Consumers
    -- lock at most one local cache before the sorted shared counters.
    IF to_regclass('aq.lane_reserve') IS NOT NULL THEN
        PERFORM FROM aq.lane_reserve r WHERE r.lane_id=ANY(ids) ORDER BY r.lane_id FOR NO KEY UPDATE;
    END IF;
    PERFORM FROM aq.scale_credit c WHERE c.lane_id=ANY(ids)
        ORDER BY c.lane_id,c.shard FOR NO KEY UPDATE;
    IF EXISTS(SELECT FROM aq._group_balances WHERE lane_id=ANY(ids) AND remaining>0) THEN
        -- A customer can release units on a channel shared with other
        -- customers. Fence the peers before the ledger, so a concurrent
        -- denial cannot reinstall a stale retry_at after the refund.
        refund_keys:=ARRAY(SELECT DISTINCT unnest(b.quota_keys) FROM aq._group_balances b
                           WHERE b.lane_id=ANY(ids) AND b.remaining>0);
        peers:=ARRAY(SELECT r.lane_id FROM aq._group_routes r WHERE r.quota_keys && refund_keys
                     EXCEPT SELECT unnest(ids) ORDER BY 1);
        IF cardinality(peers)>0 THEN
            IF to_regclass('aq.lane_reserve') IS NOT NULL THEN
                PERFORM FROM aq.lane_reserve WHERE lane_id=ANY(peers) ORDER BY lane_id FOR NO KEY UPDATE;
                UPDATE aq.lane_reserve SET retry_at=NULL WHERE lane_id=ANY(peers) AND isfinite(retry_at);
            END IF;
            PERFORM FROM aq.scale_credit WHERE lane_id=ANY(peers) ORDER BY lane_id,shard FOR NO KEY UPDATE;
            UPDATE aq.scale_credit SET retry_at=NULL WHERE lane_id=ANY(peers) AND isfinite(retry_at);
        END IF;
        PERFORM FROM aq.quota q WHERE q.quota_key=ANY(refund_keys)
            ORDER BY q.quota_key FOR NO KEY UPDATE;
        t:=clock_timestamp();
        WITH refunds AS (
            SELECT k.key COLLATE "C" AS key,sum(b.remaining) AS units FROM aq._group_balances b
            CROSS JOIN LATERAL unnest(b.quota_keys) k(key)
            WHERE b.lane_id=ANY(ids) AND b.remaining>0 AND t>=b.valid_from AND t<b.valid_until
            GROUP BY k.key COLLATE "C"
        )
        UPDATE aq.quota q SET used=q.used-r.units FROM refunds r
        WHERE q.quota_key=r.key AND t>=q.window_start AND t<q.window_start+make_interval(secs=>q.window_seconds);
    END IF;
    UPDATE aq.scale_credit SET remaining=0,valid_from=NULL,valid_until=NULL,retry_at=NULL
        WHERE lane_id=ANY(ids) AND (remaining>0 OR retry_at IS NOT NULL);
    IF to_regclass('aq.lane_reserve') IS NOT NULL THEN
        UPDATE aq.lane_reserve SET remaining=0,valid_from=NULL,valid_until=NULL,retry_at=NULL
            WHERE lane_id=ANY(ids) AND (remaining>0 OR retry_at IS NOT NULL);
    END IF;
END
$$;

-- Keep ordinary quota dimensions, canonicalize group membership, and
-- invalidate local permits only on a real change. Do not rewrite messages.
CREATE OR REPLACE FUNCTION aq.set_lane_groups(p_lane bigint,p_groups text[]) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE old_keys text[]; new_keys text[];
BEGIN
    PERFORM aq._group_admin();
    SELECT quota_keys INTO STRICT old_keys FROM aq.lane WHERE lane_id=p_lane FOR UPDATE;
    IF p_groups IS NULL OR array_ndims(p_groups)>1 OR
        (SELECT count(*) FROM aq.quota WHERE quota_key=ANY(p_groups) AND group_state IS NOT NULL)<>cardinality(p_groups) THEN
        RAISE EXCEPTION 'expected an array of distinct registered groups' USING ERRCODE='22023';
    END IF;
    new_keys:=ARRAY(SELECT k FROM unnest(old_keys) k WHERE NOT EXISTS
        (SELECT FROM aq.quota q WHERE q.quota_key=k AND q.group_state IS NOT NULL))
        || ARRAY(SELECT k FROM unnest(p_groups) k ORDER BY k COLLATE "C");
    IF old_keys IS DISTINCT FROM new_keys THEN
        PERFORM aq._settle_groups(ARRAY[p_lane]);
        UPDATE aq.lane SET quota_keys=new_keys WHERE lane_id=p_lane;
    END IF;
END
$$;
CREATE OR REPLACE FUNCTION aq._edit_group(p_lane bigint,p_key text,adding boolean) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE current_keys text[];
BEGIN
    PERFORM aq._group_admin();
    IF NOT EXISTS(SELECT FROM aq.quota WHERE quota_key=p_key AND group_state IS NOT NULL) THEN
        RAISE EXCEPTION 'unknown group %',p_key USING ERRCODE='22023';
    END IF;
    current_keys:=ARRAY(SELECT group_key FROM aq.group_members WHERE lane_id=p_lane AND group_key<>p_key);
    IF adding THEN current_keys:=array_append(current_keys,p_key); END IF;
    PERFORM aq.set_lane_groups(p_lane,current_keys);
END
$$;
CREATE OR REPLACE FUNCTION aq.attach_group(p_lane bigint,p_key text) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT aq._edit_group(p_lane,p_key,true)
$$;
CREATE OR REPLACE FUNCTION aq.detach_group(p_lane bigint,p_key text) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT aq._edit_group(p_lane,p_key,false)
$$;

-- The caller holds the group administration lock and has fenced all 16
-- slots before taking any ledger locks. Refund only the matching window.
CREATE OR REPLACE FUNCTION aq._refund_group_credit(p_key text) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE started timestamptz; refund bigint;
BEGIN
    SELECT window_start INTO STRICT started FROM aq.quota WHERE quota_key=p_key FOR NO KEY UPDATE;
    WITH balance AS MATERIALIZED (
        SELECT g.remaining AS units FROM aq.group_credit g
        WHERE g.group_key=p_key AND g.valid_from=started AND g.remaining>0
    ) SELECT sum(units) INTO refund FROM balance;
    IF refund>0 THEN
        UPDATE aq.quota SET used=used-refund WHERE quota_key=p_key;
    END IF;
    UPDATE aq.group_credit SET remaining=0,valid_from=NULL,valid_until=NULL
        WHERE group_key=p_key AND remaining>0;
END
$$;

CREATE OR REPLACE FUNCTION aq.configure_group_scale(p_key text,p_quantum integer)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM aq._group_admin();
    IF p_quantum IS NULL OR p_quantum NOT BETWEEN 0 AND 65536 OR
       NOT EXISTS (SELECT FROM aq.quota WHERE quota_key=p_key AND group_state IS NOT NULL) THEN
        RAISE EXCEPTION 'expected registered group and quantum 0..65536' USING ERRCODE='22023';
    END IF;
    PERFORM FROM aq.group_credit WHERE group_key=p_key ORDER BY shard FOR NO KEY UPDATE;
    IF FOUND THEN
        -- Retry suppression on a lane must not outlive the refund.
        PERFORM aq._settle_groups(ARRAY(SELECT DISTINCT r.lane_id FROM aq._group_routes r
            WHERE r.quota_keys @> ARRAY[p_key] ORDER BY r.lane_id));
        PERFORM aq._refund_group_credit(p_key);
        DELETE FROM aq.group_credit WHERE group_key=p_key;
    END IF;
    IF p_quantum>0 THEN
        INSERT INTO aq.group_credit(group_key,shard,quantum)
            SELECT p_key,i,p_quantum FROM generate_series(0,15) i;
    END IF;
END
$$;
REVOKE ALL ON FUNCTION aq._refund_group_credit(text),aq.configure_group_scale(text,integer) FROM PUBLIC;

-- One transaction for a state/rate change, including all pre-issued credit.
CREATE OR REPLACE FUNCTION aq._change_group(p_key text,p_state text,p_capacity bigint,p_window interval)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    policy aq.quota%ROWTYPE;
    shared boolean;
    ids bigint[];
    seconds integer;
    cap bigint:=coalesce(p_capacity,9223372036854775807::bigint);
    t timestamptz;
    width interval;
BEGIN
    PERFORM aq._group_admin();
    SELECT * INTO policy FROM aq.quota WHERE quota_key=p_key AND group_state IS NOT NULL;
    IF NOT FOUND THEN RAISE EXCEPTION 'unknown group %',p_key USING ERRCODE='22023'; END IF;
    IF p_state IS NOT NULL THEN
        IF p_state=policy.group_state THEN RETURN; END IF;
    ELSE
        seconds:=aq._group_seconds(p_window,p_capacity);
        IF cap=policy.capacity AND seconds=policy.window_seconds THEN RETURN; END IF;
    END IF;
    IF policy.group_state='CANCELLED' THEN
        RAISE EXCEPTION 'group % is cancelled',p_key USING ERRCODE='55000';
    END IF;
    -- Publishers lock the route, unbuffered claims lock the ledger,
    -- prepaid claims lock their local caches. Fence only the relevant sets,
    -- always in this order. A soft pause leaves the publish route open.
    IF p_state IS NOT NULL AND
       (policy.group_state IN ('ACTIVE','PAUSED'))<>(p_state IN ('ACTIVE','PAUSED')) THEN
        PERFORM FROM aq.lane l WHERE l.quota_keys @> ARRAY[p_key]
            ORDER BY l.lane_id FOR UPDATE;
    ELSIF p_state IS NOT NULL AND (policy.group_state='PAUSED' OR p_state='PAUSED') THEN
        PERFORM aq._fence_sleep_routes(p_key);
    END IF;
    PERFORM FROM aq.group_credit WHERE group_key=p_key ORDER BY shard FOR NO KEY UPDATE;
    shared:=FOUND;
    ids:=ARRAY(SELECT DISTINCT r.lane_id FROM aq._group_routes r
               WHERE r.quota_keys @> ARRAY[p_key] ORDER BY r.lane_id);
    PERFORM aq._settle_groups(ids);
    IF shared THEN PERFORM aq._refund_group_credit(p_key); END IF;
    IF p_state IS NOT NULL THEN
        UPDATE aq.quota SET group_state=p_state WHERE quota_key=p_key;
        IF p_state='PAUSED' OR policy.group_state='PAUSED' THEN
            PERFORM aq._pause_timer(p_key,p_state='PAUSED');
        END IF;
        IF (policy.group_state IN ('ACTIVE','PAUSED'))<>(p_state IN ('ACTIVE','PAUSED')) THEN
            UPDATE aq.lane l SET accepting=NOT EXISTS (SELECT FROM aq.quota q
                WHERE q.quota_key=ANY(l.quota_keys) AND q.group_state IN ('STOPPED','CANCELLED','DRAINING'))
                WHERE l.quota_keys @> ARRAY[p_key];
        END IF;
    ELSE
        SELECT * INTO STRICT policy FROM aq.quota WHERE quota_key=p_key FOR NO KEY UPDATE;
        IF seconds=policy.window_seconds THEN
            UPDATE aq.quota SET capacity=cap WHERE quota_key=p_key;
        ELSE
            -- A new window cannot reconstruct prior subwindow consumption.
            -- Start at its next boundary, never reopen by toggling the width.
            t:=clock_timestamp();
            width:=make_interval(secs=>seconds);
            UPDATE aq.quota SET capacity=cap,window_seconds=seconds,window_start=NULL,used=0,
                group_hold_until=greatest(group_hold_until,
                    CASE WHEN policy.window_start IS NOT NULL OR policy.group_hold_until>t
                         THEN date_bin(width,t,'epoch'::timestamptz)+width END)
            WHERE quota_key=p_key;
        END IF;
    END IF;
END
$$;

CREATE OR REPLACE FUNCTION aq.set_group_rate(p_key text,p_capacity bigint,p_window interval DEFAULT interval '1 second')
RETURNS void LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT aq._change_group(p_key,NULL,p_capacity,p_window)
$$;
CREATE OR REPLACE FUNCTION aq.set_group_state(p_key text,p_state text)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_state IS NULL OR p_state NOT IN ('ACTIVE','PAUSED','DRAINING','STOPPED','CANCELLED') THEN
        RAISE EXCEPTION 'invalid group state' USING ERRCODE='22023';
    END IF;
    PERFORM aq._change_group(p_key,p_state,NULL,NULL);
END
$$;
CREATE OR REPLACE FUNCTION aq.pause_group(p_key text) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT aq.set_group_state(p_key,'PAUSED')
$$;
CREATE OR REPLACE FUNCTION aq.resume_group(p_key text) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT aq.set_group_state(p_key,'ACTIVE')
$$;

REVOKE ALL ON TABLE aq.group_info,aq.group_members,aq._group_balances,aq._group_routes FROM PUBLIC;
REVOKE ALL ON FUNCTION aq._group_admin(),aq._group_lane(),aq._check_group_publish(bigint),
    aq._has_groups(bigint),aq._group_seconds(interval,bigint),aq._settle_groups(bigint[]),
    aq._edit_group(bigint,text,boolean),aq._change_group(text,text,bigint,interval),
    aq.create_group(text,bigint,interval),aq.attach_group(bigint,text),aq.detach_group(bigint,text),
    aq.set_lane_groups(bigint,text[]),aq.set_group_rate(text,bigint,interval),
    aq.set_group_state(text,text),aq.pause_group(text),aq.resume_group(text) FROM PUBLIC;
COMMIT;
