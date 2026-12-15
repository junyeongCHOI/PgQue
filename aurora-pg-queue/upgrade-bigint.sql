-- Offline upgrade from a stock aq 0.9 full / S1 database. Run from psql as the
-- original owner, after a backup. Stop workers, publishers and cron beforehand.
-- One transaction, no CASCADE. See bigint.md before use.
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL search_path=pg_catalog,pg_temp;
SET LOCAL lock_timeout='10s';
SET LOCAL TIME ZONE 'UTC';
DO $pre$
BEGIN
    IF (SELECT nspowner FROM pg_namespace WHERE nspname='aq') IS DISTINCT FROM current_user::regrole OR
       to_regclass('aq.s1_recent') IS NULL OR to_regclass('aq.group_timer') IS NULL OR
       (SELECT atttypid FROM pg_attribute WHERE attrelid='aq.lane'::regclass AND attname='lane_id') IS DISTINCT FROM 'integer'::regtype THEN
        RAISE EXCEPTION 'Requires unconverted stock 0.9 as schema owner';
    END IF;
    IF EXISTS (SELECT FROM pg_namespace n CROSS JOIN LATERAL aclexplode(n.nspacl) a
        WHERE n.nspname='aq' AND a.privilege_type='CREATE' AND a.grantee<>n.nspowner) OR
       EXISTS (SELECT FROM pg_type WHERE typnamespace='aq'::regnamespace AND typowner<>current_user::regrole) OR
       EXISTS (SELECT FROM pg_class c WHERE c.relnamespace='aq'::regnamespace AND
         (c.relowner<>current_user::regrole OR c.relrowsecurity OR c.relforcerowsecurity)) OR
       EXISTS (SELECT FROM pg_proc WHERE pronamespace='aq'::regnamespace AND proowner<>current_user::regrole) OR
       EXISTS (SELECT FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid
               WHERE c.relnamespace='aq'::regnamespace AND a.attacl IS NOT NULL) THEN
        RAISE EXCEPTION 'Nonstandard ownership, policies or column grants require a custom upgrade';
    END IF;
END
$pre$;
LOCK TABLE aq.lane,aq.quota,aq.s1_job,aq.s1_history,aq.s1_recent IN ACCESS EXCLUSIVE MODE;
SELECT to_regclass('aq.job') IS NOT NULL AS full_install, to_regclass('aq.cron_lane_cursor') IS NOT NULL AS had_cron \gset

-- Identify functions whose signatures or result types changed, not just
-- similarly named overloads. Preserve explicit service-role grants.
CREATE TEMP TABLE aq_old_functions ON COMMIT DROP AS
SELECT p.oid, p.oid::regprocedure::text AS original,
       format('aq.%I(%s)',p.proname,CASE WHEN p.proname='_pause_timer' THEN 'text,boolean'
         ELSE array_to_string(ARRAY(SELECT CASE
            WHEN p.proargnames[i+1]='p_lane' THEN 'bigint'
            WHEN p.proname='_settle_groups' THEN 'bigint[]'
            ELSE format_type(p.proargtypes[i],NULL) END
            FROM generate_series(0,p.pronargs-1) i),',') END) AS target
FROM pg_proc p WHERE p.pronamespace='aq'::regnamespace AND p.prokind='f'
 AND ('p_lane'=ANY(p.proargnames) OR 'lane_id'=ANY(p.proargnames)
      OR p.proname IN ('_pause_timer','_settle_groups'));
CREATE TEMP TABLE aq_restore_acl ON COMMIT DROP AS
SELECT format('GRANT EXECUTE ON FUNCTION %s TO %I%s',f.target,
       pg_get_userbyid(a.grantee),CASE WHEN a.is_grantable THEN ' WITH GRANT OPTION' ELSE '' END) AS ddl
FROM aq_old_functions f JOIN pg_proc p ON p.oid=f.oid
CROSS JOIN LATERAL aclexplode(p.proacl) a WHERE a.grantee NOT IN (p.proowner,0)
UNION ALL
SELECT format('GRANT %s ON %s aq.%I TO %I%s',a.privilege_type,
       CASE WHEN c.relkind='S' THEN 'SEQUENCE' ELSE 'TABLE' END,c.relname,
       pg_get_userbyid(a.grantee),CASE WHEN a.is_grantable THEN ' WITH GRANT OPTION' ELSE '' END)
FROM pg_class c CROSS JOIN LATERAL aclexplode(c.relacl) a WHERE c.relnamespace='aq'::regnamespace
 AND a.grantee NOT IN (c.relowner,0) AND (c.relkind='v' OR c.relname ~ '^job(_[0-9]+|_job_id_seq)?$');

DROP VIEW IF EXISTS aq.group_hibernation,aq.group_members,aq._group_balances,
    aq.block_dlq,aq.once_dlq,aq.schedule_minutes,aq.s1_dlq;
DO $f$
DECLARE r record;
BEGIN
    FOR r IN SELECT original FROM aq_old_functions LOOP
        EXECUTE format('DROP FUNCTION %s',r.original);
    END LOOP;
END
$f$;
\if :full_install
-- PostgreSQL cannot alter a hash partition key in place. Re-route through the
-- new parent and preserve both the identity high-water mark and the lease.
LOCK TABLE aq.job IN ACCESS EXCLUSIVE MODE;
DO $custom$
BEGIN
    IF EXISTS (SELECT FROM pg_trigger WHERE tgrelid IN (SELECT relid FROM pg_partition_tree('aq.job')) AND NOT tgisinternal)
       OR (SELECT count(*) FROM pg_partition_tree('aq.job'))<>17
       OR (SELECT array_agg(attname::text ORDER BY attnum) FROM pg_attribute WHERE attrelid='aq.job'::regclass
           AND attnum>0 AND NOT attisdropped)<>ARRAY['lane_id','job_id','payload','expires_at','visible_at','generation','hibernated'] THEN
        RAISE EXCEPTION 'Unsupported customized aq.job';
    END IF;
END
$custom$;
CREATE TEMP TABLE aq_old_job ON COMMIT DROP AS SELECT * FROM aq.job;
CREATE TEMP TABLE aq_old_seq ON COMMIT DROP AS SELECT last_value,is_called FROM aq.job_job_id_seq;
DROP TABLE aq.job;
\endif

CREATE TEMP TABLE aq_restore_fks ON COMMIT DROP AS
SELECT c.conrelid::regclass::text AS tbl,c.conname,pg_get_constraintdef(c.oid) AS def
FROM pg_constraint c JOIN pg_attribute a ON a.attrelid=c.conrelid AND a.attnum=ANY(c.conkey)
WHERE c.connamespace='aq'::regnamespace AND c.contype='f' AND c.conparentid=0 AND a.attname='lane_id';
DO $convert$
DECLARE r record;
BEGIN
    FOR r IN SELECT * FROM aq_restore_fks LOOP
        EXECUTE format('ALTER TABLE %s DROP CONSTRAINT %I',r.tbl,r.conname);
    END LOOP;
    FOR r IN SELECT c.relname,a.attname FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid
        WHERE c.relnamespace='aq'::regnamespace AND c.relkind IN ('r','p') AND NOT c.relispartition
          AND a.attname IN ('lane_id','last_lane') AND a.atttypid='integer'::regtype
    LOOP
        EXECUTE format('ALTER TABLE aq.%I ALTER COLUMN %I TYPE bigint',r.relname,r.attname);
    END LOOP;
    FOR r IN SELECT * FROM aq_restore_fks LOOP
        EXECUTE format('ALTER TABLE %s ADD CONSTRAINT %I %s',r.tbl,r.conname,r.def);
    END LOOP;
END
$convert$;
\if :full_install
-- Install before queue.sql as the same schema owner. Fixed windows are
-- aligned to multiples of window_seconds since Unix epoch, on the DB clock.
-- A permit authorizes one attempt at claim time; redelivery needs a new permit.
-- A client can spend an entire window's capacity on each side of a boundary.

CREATE SCHEMA IF NOT EXISTS aq;

CREATE TABLE IF NOT EXISTS aq.quota (
    quota_key text COLLATE "C" PRIMARY KEY
        CHECK (btrim(quota_key) <> '' AND octet_length(quota_key) <= 256),
    window_seconds integer NOT NULL CHECK (window_seconds > 0),
    capacity bigint NOT NULL CHECK (capacity > 0),
    window_start timestamptz,
    used bigint NOT NULL DEFAULT 0
) WITH (fillfactor = 70);

-- NULL group_state keeps ordinary quota keys outside group administration.
ALTER TABLE aq.quota ADD COLUMN IF NOT EXISTS group_state text
    CHECK (group_state IN ('ACTIVE','PAUSED','DRAINING','STOPPED','CANCELLED')),
    ADD COLUMN IF NOT EXISTS group_hold_until timestamptz;
-- Keep the exact prior charge on a decrease below actual use, including
-- when the operator increases the budget again in the same window.
DO $limits$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid='aq.quota'::regclass
                   AND conname='quota_used_policy') THEN
        ALTER TABLE aq.quota DROP CONSTRAINT IF EXISTS quota_check,
            ADD CONSTRAINT quota_used_policy CHECK (used>=0 AND (group_state IS NOT NULL OR used<=capacity));
    END IF;
END
$limits$;

-- Repeatable setup. Changing a live policy requires a coordinated administrative
-- cutover. Silently resetting its counter would reopen the current window.
CREATE OR REPLACE FUNCTION aq.set_quota(
    i_key text, i_window_seconds integer, i_capacity bigint
) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF i_key IS NULL OR btrim(i_key) = '' OR octet_length(i_key) > 256
       OR i_window_seconds IS NULL OR i_window_seconds < 1
       OR i_capacity IS NULL OR i_capacity < 1 THEN
        RAISE EXCEPTION 'invalid quota key, window length, or capacity'
            USING ERRCODE = '22023';
    END IF;
    INSERT INTO aq.quota (quota_key, window_seconds, capacity)
    VALUES (i_key, i_window_seconds, i_capacity)
    ON CONFLICT (quota_key) DO NOTHING;
    IF NOT EXISTS (
        SELECT 1 FROM aq.quota AS q WHERE q.quota_key = i_key
          AND q.window_seconds = i_window_seconds AND q.capacity = i_capacity
    ) THEN
        RAISE EXCEPTION 'quota % already exists with a different policy', i_key
            USING ERRCODE = '22023';
    END IF;
END
$$;

-- Acquire all relevant writer-row locks in the same bytewise order for every
-- lane. Validates a lane's immutable set. Intended for a single claim call in
-- a short READ COMMITTED transaction. Locks last until transaction end.
CREATE OR REPLACE FUNCTION aq.lock_quota_keys(i_keys text[])
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE
    v_count integer := coalesce(cardinality(i_keys), 0);
    v_distinct integer;
    v_locked integer;
BEGIN
    IF v_count = 0 THEN RETURN; END IF;
    IF array_ndims(i_keys) <> 1 THEN
        RAISE EXCEPTION 'invalid quota key list' USING ERRCODE = '22023';
    END IF;
    PERFORM q.quota_key FROM aq.quota AS q WHERE q.quota_key = ANY(i_keys)
    ORDER BY q.quota_key FOR NO KEY UPDATE;
    GET DIAGNOSTICS v_locked = ROW_COUNT;
    -- The constrained unique primary key yields one row per distinct valid
    -- key. Expand and classify the input array only when the count differs.
    IF v_locked <> v_count THEN
        IF EXISTS (SELECT 1 FROM unnest(i_keys) AS k(value)
                   WHERE k.value IS NULL OR btrim(k.value) = '' OR octet_length(k.value) > 256) THEN
            RAISE EXCEPTION 'invalid quota key list' USING ERRCODE = '22023';
        END IF;
        SELECT count(DISTINCT k.value COLLATE "C") INTO v_distinct FROM unnest(i_keys) AS k(value);
        IF v_distinct <> v_count THEN
            RAISE EXCEPTION 'quota keys must be unique' USING ERRCODE = '22023';
        END IF;
        RAISE EXCEPTION 'unknown quota key in %', i_keys USING ERRCODE = '22023';
    END IF;
END
$$;

-- Returns the largest admissible prefix of wanted; every admitted message
-- spends one unit from every listed dimension. If some messages are denied,
-- retry_at is the earliest useful recheck assuming no competing admissions.
-- Concurrent lanes sharing a key intentionally serialize on its writer row.
-- Private implementation. Its caller already owns every row lock in i_keys.
-- Pass the post-lock clock sample used to check TTL and timestamp dispatch.
-- An admission on a second boundary must be charged to its own window.
CREATE OR REPLACE FUNCTION aq._take_locked_quota_at(
    i_keys text[], i_wanted integer, p_now timestamptz
)
RETURNS TABLE(granted integer, retry_at timestamptz)
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE
    v_epoch CONSTANT timestamptz := '1970-01-01 00:00:00+00';
    v_quota aq.quota%ROWTYPE;
    v_seconds integer;
    v_uniform boolean := true;
    v_width interval;
    v_start timestamptz;
    v_next timestamptz;
    v_available bigint;
BEGIN
    IF i_wanted IS NULL OR i_wanted < 1 THEN
        RAISE EXCEPTION 'requested permit count must be positive'
            USING ERRCODE = '22023';
    END IF;
    IF p_now IS NULL OR NOT isfinite(p_now) THEN
        RAISE EXCEPTION 'finite admission timestamp required' USING ERRCODE = '22023';
    END IF;
    granted := i_wanted;
    retry_at := NULL;
    IF coalesce(cardinality(i_keys), 0) = 0 THEN
        RETURN NEXT;
        RETURN;
    END IF;
    FOR v_quota IN SELECT * FROM aq.quota AS q WHERE q.quota_key = ANY(i_keys)
    LOOP
        -- Inspect the same locked tuple already needed for rate accounting.
        IF v_quota.group_state IS NOT NULL THEN
            IF v_quota.group_state NOT IN ('ACTIVE','DRAINING') THEN
                granted:=0; retry_at:='infinity'; RETURN NEXT; RETURN;
            ELSIF v_quota.group_hold_until>p_now AND v_quota.capacity<9223372036854775807 THEN
                granted:=0; retry_at:=v_quota.group_hold_until; RETURN NEXT; RETURN;
            END IF;
        END IF;
        -- Provider, tenant and channel usually have the same window. Compute
        -- the boundary once and reuse it when updating all three rows.
        IF v_seconds IS DISTINCT FROM v_quota.window_seconds THEN
            IF v_seconds IS NOT NULL THEN v_uniform := false; END IF;
            v_seconds := v_quota.window_seconds;
            v_width := make_interval(secs => v_seconds);
            v_start := date_bin(v_width, p_now, v_epoch);
        END IF;
        v_next := v_start + v_width;
        IF v_quota.window_start > v_start THEN
            -- If the wall clock moves backwards, never reopen a past window.
            v_available := 0;
            v_next := v_quota.window_start;
            IF v_quota.used >= v_quota.capacity THEN
                v_next := v_next + v_width;
            END IF;
        ELSIF v_quota.window_start = v_start THEN
            v_available := greatest(0,v_quota.capacity - v_quota.used);
        ELSE
            v_available := v_quota.capacity;
        END IF;
        IF v_available < granted THEN
            granted := v_available::integer;
            retry_at := v_next;
        ELSIF v_available = granted THEN
            retry_at := greatest(retry_at, v_next);
        END IF;
    END LOOP;
    IF granted = i_wanted THEN retry_at := NULL; END IF;
    IF granted > 0 AND v_uniform THEN
        UPDATE aq.quota AS q
        SET window_start = v_start,
            used = granted + CASE WHEN q.window_start = v_start THEN q.used ELSE 0::bigint END
        WHERE q.quota_key = ANY(i_keys);
    ELSIF granted > 0 THEN
        UPDATE aq.quota AS q
        SET window_start = date_bin(make_interval(secs => q.window_seconds), p_now, v_epoch),
            used = granted + CASE
                WHEN q.window_start = date_bin(make_interval(secs => q.window_seconds), p_now, v_epoch)
                THEN q.used ELSE 0::bigint END
        WHERE q.quota_key = ANY(i_keys);
    END IF;
    RETURN NEXT;
END
$$;

-- Compatibility for existing callers which don't record a dispatch timestamp.
CREATE OR REPLACE FUNCTION aq._take_locked_quota(i_keys text[], i_wanted integer)
RETURNS TABLE(granted integer, retry_at timestamptz)
LANGUAGE sql SET search_path = pg_catalog AS $$
    SELECT * FROM aq._take_locked_quota_at(i_keys, i_wanted, clock_timestamp())
$$;

CREATE OR REPLACE FUNCTION aq.take_quota(i_keys text[], i_wanted integer)
RETURNS TABLE(granted integer, retry_at timestamptz)
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    PERFORM aq.lock_quota_keys(i_keys);
    RETURN QUERY SELECT q.granted, q.retry_at
                 FROM aq._take_locked_quota_at(i_keys, i_wanted, clock_timestamp()) AS q;
END
$$;

REVOKE ALL ON TABLE aq.quota FROM PUBLIC;
REVOKE ALL ON FUNCTION aq.set_quota(text, integer, bigint),
                       aq.lock_quota_keys(text[]), aq.take_quota(text[], integer),
                       aq._take_locked_quota(text[],integer),
                       aq._take_locked_quota_at(text[],integer,timestamptz)
FROM PUBLIC;

-- Install quota.sql first, then run this file as the same owner in a new database/schema.
-- All application calls use the writer. Grant specific functions and schema USAGE to trusted
-- service roles only. A lane is a routing boundary, not an authorization boundary.

CREATE TABLE IF NOT EXISTS aq.lane (
    lane_id bigint PRIMARY KEY,
    quota_keys text[] NOT NULL DEFAULT ARRAY[]::text[]
);

-- One row per outstanding job, removed by a successful ACK. Multiple workers can
-- compete for a lane. Delivery is at least once; job IDs are unique on this writer.
-- Scheduling uses a timestamp index. Only the lane's partition is visited.
CREATE TABLE IF NOT EXISTS aq.job (
    lane_id bigint NOT NULL REFERENCES aq.lane,
    job_id bigint GENERATED ALWAYS AS IDENTITY (CACHE 256),
    payload text NOT NULL,
    expires_at timestamptz,
    visible_at timestamptz NOT NULL,
    generation bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (lane_id, job_id)
) PARTITION BY HASH (lane_id);

DO $$
BEGIN
    FOR i IN 0..15 LOOP
        EXECUTE format(
            'CREATE TABLE aq.%I PARTITION OF aq.job FOR VALUES WITH (modulus 16, remainder %s)',
            'job_' || i, i
        );
    END LOOP;
END
$$;

ALTER TABLE aq.job ADD COLUMN IF NOT EXISTS hibernated boolean NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS job_sleeping ON aq.job(lane_id) WHERE hibernated;
CREATE INDEX IF NOT EXISTS job_due ON aq.job (lane_id, visible_at, job_id) WHERE NOT hibernated;
CREATE INDEX IF NOT EXISTS job_expiry ON aq.job (lane_id, expires_at) WHERE expires_at IS NOT NULL;

CREATE OR REPLACE FUNCTION aq._deadline(p_now timestamptz, p_duration interval)
RETURNS timestamptz LANGUAGE plpgsql STABLE STRICT SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    deadline timestamptz;
BEGIN
    IF NOT isfinite(p_duration) THEN
        RAISE EXCEPTION 'duration must be finite' USING ERRCODE = '22023';
    END IF;
    deadline := p_now + p_duration;
    IF deadline <= p_now THEN
        RAISE EXCEPTION 'duration must end in the future' USING ERRCODE = '22023';
    END IF;
    RETURN deadline;
END
$$;

CREATE OR REPLACE FUNCTION aq.enqueue(p_lane bigint, p_payload text, p_ttl interval DEFAULT NULL)
RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    cold boolean := aq._publish_cold(p_lane); id bigint;
BEGIN
    INSERT INTO aq.job (hibernated,lane_id, payload, visible_at, expires_at)
    VALUES (cold,p_lane, p_payload, statement_timestamp(), aq._deadline(statement_timestamp(), p_ttl))
    RETURNING job_id INTO id;
    RETURN id;
END
$$;

CREATE OR REPLACE FUNCTION aq.enqueue_batch(p_lane bigint, p_payloads text[], p_ttl interval DEFAULT NULL)
RETURNS SETOF bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    cold boolean := aq._publish_cold(p_lane);
    expires timestamptz := aq._deadline(statement_timestamp(), p_ttl);
BEGIN
    IF p_payloads IS NULL OR array_ndims(p_payloads) > 1 THEN
        RAISE EXCEPTION 'provide a one-dimensional payload array' USING ERRCODE = '22023';
    END IF;
    RETURN QUERY INSERT INTO aq.job (hibernated,lane_id, payload, visible_at, expires_at)
        SELECT cold,p_lane, p, statement_timestamp(), expires FROM unnest(p_payloads) AS u(p)
        RETURNING job_id;
END
$$;

-- One independent transaction for claim, one for ACK when using autocommit.
-- Admission is charged once per lease issuance, including a reissue after a crash.
-- Check expires_at and lease_until before starting long-delayed external work.
CREATE OR REPLACE FUNCTION aq.claim(p_lane bigint, p_limit integer DEFAULT 1,
                         p_lease interval DEFAULT interval '30 seconds')
RETURNS TABLE(job_id bigint, generation bigint, payload text,
              expires_at timestamptz, lease_until timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    keys text[];
    cutoff timestamptz := clock_timestamp();
    lease_end timestamptz;
    ids bigint[];
    one_id bigint;
    one_expiry timestamptz;
    grant_count integer;
    next_time timestamptz;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 OR p_lease IS NULL THEN
        RAISE EXCEPTION 'claim needs a limit of 1..10000 and a finite positive lease'
            USING ERRCODE = '22023';
    END IF;
    lease_end := aq._deadline(cutoff, p_lease);
    IF p_limit = 1 THEN
        -- Preserve the missing-lane error, including an otherwise empty poll.
        -- The candidate lock keeps its expiration and ownership stable until commit.
        SELECT l.quota_keys, c.job_id, c.expires_at INTO STRICT keys, one_id, one_expiry
        FROM aq.lane AS l LEFT JOIN LATERAL (
            SELECT j.job_id, j.expires_at FROM aq.job AS j
            WHERE NOT j.hibernated AND j.lane_id = l.lane_id AND j.lane_id = p_lane
              AND j.visible_at <= cutoff AND (j.expires_at IS NULL OR j.expires_at > cutoff)
            ORDER BY j.visible_at, j.job_id LIMIT 1 FOR NO KEY UPDATE OF j SKIP LOCKED
        ) AS c ON true WHERE l.lane_id = p_lane FOR KEY SHARE OF l;
        IF one_id IS NULL THEN RETURN; END IF;

        IF cardinality(keys) > 0 THEN PERFORM aq.lock_quota_keys(keys); END IF;
        cutoff := clock_timestamp();
        IF one_expiry <= cutoff THEN RETURN; END IF;
        IF cardinality(keys) > 0 THEN
            SELECT q.granted, q.retry_at INTO STRICT grant_count, next_time
            FROM aq._take_locked_quota(keys, 1) AS q;
            IF grant_count = 0 THEN
                UPDATE aq.job AS j SET visible_at = next_time
                WHERE j.lane_id = p_lane AND j.job_id = one_id AND NOT (SELECT aq._has_groups(p_lane));
                RETURN;
            END IF;
        END IF;
        lease_end := aq._deadline(cutoff, p_lease);
        RETURN QUERY UPDATE aq.job AS j SET visible_at = lease_end, generation = j.generation + 1
        WHERE j.lane_id = p_lane AND j.job_id = one_id
        RETURNING j.job_id, j.generation, j.payload, j.expires_at, j.visible_at;
        RETURN;
    END IF;
    SELECT l.quota_keys INTO STRICT keys FROM aq.lane AS l WHERE l.lane_id = p_lane FOR KEY SHARE OF l;

    -- Lock candidates before touching quota. Empty polls do not acquire a global
    -- counter lock. Each call acquires exactly one lane's sorted set of quota locks.
    SELECT array_agg(p.job_id ORDER BY p.visible_at, p.job_id) INTO ids
    FROM (
        SELECT j.job_id, j.visible_at FROM aq.job AS j
        WHERE NOT j.hibernated AND j.lane_id = p_lane AND j.visible_at <= cutoff
          AND (j.expires_at IS NULL OR j.expires_at > cutoff)
        ORDER BY j.visible_at, j.job_id LIMIT p_limit FOR UPDATE SKIP LOCKED
    ) AS p;
    IF ids IS NULL THEN RETURN; END IF;

    IF cardinality(keys) = 0 THEN
        -- Direct primary-key lookups avoid a generic UPDATE...FROM plan that
        -- can compare a whole backlogged lane against each candidate in turn.
        cutoff := clock_timestamp();
        lease_end := aq._deadline(cutoff, p_lease);
        RETURN QUERY UPDATE aq.job AS j SET visible_at = lease_end, generation = j.generation + 1
        WHERE j.lane_id = p_lane AND j.job_id = ANY(ids)
          AND (j.expires_at IS NULL OR j.expires_at > cutoff)
        RETURNING j.job_id, j.generation, j.payload, j.expires_at, j.visible_at;
        RETURN;
    END IF;

    PERFORM aq.lock_quota_keys(keys);
    cutoff := clock_timestamp();
    lease_end := aq._deadline(cutoff, p_lease);
    -- Time can advance while a different lane holds a shared quota row.
    SELECT array_agg(u.id ORDER BY u.ord) INTO ids
    FROM unnest(ids) WITH ORDINALITY AS u(id, ord)
    JOIN aq.job AS j ON j.lane_id = p_lane AND j.job_id = u.id
    WHERE j.expires_at IS NULL OR j.expires_at > cutoff;
    IF ids IS NULL THEN RETURN; END IF;

    SELECT q.granted, q.retry_at INTO STRICT grant_count, next_time
    FROM aq._take_locked_quota(keys, cardinality(ids)) AS q;
    IF grant_count < cardinality(ids) THEN
        UPDATE aq.job AS j SET visible_at = next_time
        WHERE j.lane_id = p_lane AND j.job_id = ANY(ids[grant_count+1:cardinality(ids)]) AND NOT (SELECT aq._has_groups(p_lane));
    END IF;
    IF grant_count > 0 THEN
        RETURN QUERY
        UPDATE aq.job AS j SET visible_at = lease_end, generation = j.generation + 1
        WHERE j.lane_id = p_lane AND j.job_id = ANY(ids[1:grant_count])
        RETURNING j.job_id, j.generation, j.payload, j.expires_at, j.visible_at;
    END IF;
END
$$;

-- The generation is a fencing token: after a reissue old holders cannot ACK.
-- A late ACK from the latest holder is accepted until reissue or physical expiry.
-- A lost ACK response retried after deletion returns false; downstream effects
-- should use (writer identity, lane_id, job_id) as an idempotency key.
CREATE OR REPLACE FUNCTION aq.ack(p_lane bigint, p_job_id bigint, p_generation bigint)
RETURNS boolean LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    WITH done AS (
        DELETE FROM aq.job AS j
        WHERE j.lane_id = p_lane AND j.job_id = p_job_id
          AND j.generation = p_generation AND p_generation > 0
        RETURNING 1
    )
    SELECT EXISTS (SELECT FROM done)
$$;

CREATE OR REPLACE FUNCTION aq.ack_batch(p_lane bigint, p_ids bigint[], p_generations bigint[])
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    completed integer;
BEGIN
    IF p_ids IS NULL OR p_generations IS NULL OR array_ndims(p_ids) > 1
       OR array_ndims(p_generations) > 1 OR cardinality(p_ids) <> cardinality(p_generations) THEN
        RAISE EXCEPTION 'provide equally sized one-dimensional id and generation arrays'
            USING ERRCODE = '22023';
    END IF;
    DELETE FROM aq.job AS j USING unnest(p_ids, p_generations) AS u(id, gen)
    WHERE j.lane_id = p_lane AND j.job_id = u.id AND j.generation = u.gen AND u.gen > 0;
    GET DIAGNOSTICS completed = ROW_COUNT;
    RETURN completed;
END
$$;

-- Run periodically on every lane. Only remove expired jobs with no active lease;
-- a worker that started before expiry can still record completion. Delayed
-- quota-denied rows (generation 0) have no active worker and can be pruned now.
CREATE OR REPLACE FUNCTION aq.prune_expired(p_lane bigint, p_limit integer DEFAULT 1000)
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    cutoff timestamptz := clock_timestamp();
    pruned integer;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'prune limit must be 1..10000' USING ERRCODE = '22023';
    END IF;
    WITH picked AS (
        SELECT j.job_id FROM aq.job AS j
        WHERE j.lane_id = p_lane AND j.expires_at <= cutoff
          AND (j.visible_at <= cutoff OR j.generation = 0)
        ORDER BY j.expires_at LIMIT p_limit FOR UPDATE SKIP LOCKED
    )
    DELETE FROM aq.job AS j USING picked AS p WHERE j.lane_id = p_lane AND j.job_id = p.job_id;
    GET DIAGNOSTICS pruned = ROW_COUNT;
    RETURN pruned;
END
$$;

REVOKE ALL ON FUNCTION aq._deadline(timestamptz, interval),
    aq.enqueue(bigint,text,interval), aq.enqueue_batch(bigint,text[],interval),
    aq.claim(bigint,integer,interval), aq.ack(bigint,bigint,bigint),
    aq.ack_batch(bigint,bigint[],bigint[]), aq.prune_expired(bigint,integer)
    FROM PUBLIC;
-- Optional grouped worker API. Install after quota.sql and queue.sql under the same owner.
-- Each pack contains 1..1000 items with one lane, expiration and quota-key set.
-- Each item is identified by (writer, lane_id, pack_id, 1-based offset).
-- Receive one contiguous range per call and ACK the entire returned range after
-- processing every member. A crash replays from the first unacknowledged offset.

CREATE TABLE IF NOT EXISTS aq.pack_state (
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

-- Claim/lease/partial ACK update only the small state row. The immutable
-- array (and any TOAST storage) is written once. Terminal cleanup is per pack.
CREATE TABLE IF NOT EXISTS aq.pack_data (
    lane_id bigint NOT NULL,
    pack_id bigint NOT NULL,
    payloads text[] NOT NULL,
    PRIMARY KEY (lane_id, pack_id),
    FOREIGN KEY (lane_id, pack_id) REFERENCES aq.pack_state ON DELETE CASCADE
);
ALTER TABLE aq.pack_state ADD COLUMN IF NOT EXISTS hibernated boolean NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS pack_state_sleeping ON aq.pack_state(lane_id) WHERE hibernated;
CREATE INDEX IF NOT EXISTS pack_due ON aq.pack_state(lane_id, visible_at, pack_id) WHERE NOT hibernated;
CREATE INDEX IF NOT EXISTS pack_expiry ON aq.pack_state(lane_id, expires_at) WHERE expires_at IS NOT NULL;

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

CREATE OR REPLACE FUNCTION aq.ack_pack(p_lane bigint, p_pack_id bigint, p_generation bigint)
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

CREATE OR REPLACE FUNCTION aq.prune_expired_packs(p_lane bigint, p_limit integer DEFAULT 1000)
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
-- Optional single-message admission with bounded, per-lane permit reservations.
-- Install after queue.sql. All participating lanes must use the same writer.

CREATE TABLE IF NOT EXISTS aq.lane_reserve (
    lane_id bigint PRIMARY KEY REFERENCES aq.lane ON DELETE CASCADE,
    block_size integer NOT NULL CHECK (block_size BETWEEN 1 AND 1024),
    quota_keys text[] NOT NULL,
    remaining integer NOT NULL DEFAULT 0 CHECK (remaining >= 0 AND remaining <= block_size),
    valid_from timestamptz,
    valid_until timestamptz
) WITH (fillfactor = 70);

-- Only the holder of this lane's row lock writes a denial. It commits or
-- rolls back with the corresponding quota charge. While this timestamp is
-- in the future and no reservation remains, at least one dimension cannot
-- reopen. Key changes and reservation reconfiguration invalidate the cache.
ALTER TABLE aq.lane_reserve ADD COLUMN IF NOT EXISTS retry_at timestamptz;

-- Administrative operations follow lane -> reserve order. A policy change
-- discards unused permits without adding them back to a shared counter.
CREATE OR REPLACE FUNCTION aq._reset_reserve() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    UPDATE aq.lane_reserve SET quota_keys = NEW.quota_keys, remaining = 0,
        valid_from = NULL, valid_until = NULL, retry_at = NULL WHERE lane_id = NEW.lane_id;
    RETURN NULL;
END
$$;
CREATE OR REPLACE TRIGGER reset_reserve_after_policy_change AFTER UPDATE OF quota_keys ON aq.lane
FOR EACH ROW WHEN (OLD.quota_keys IS DISTINCT FROM NEW.quota_keys)
EXECUTE FUNCTION aq._reset_reserve();

CREATE OR REPLACE FUNCTION aq.configure_reserve(p_lane bigint, p_block_size integer) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    keys text[];
BEGIN
    IF p_block_size IS NULL OR p_block_size NOT BETWEEN 1 AND 1024 THEN
        RAISE EXCEPTION 'reserve block size must be 1..1024' USING ERRCODE = '22023';
    END IF;
    -- Serialize first provisioning with group policy changes. A newly
    -- created cache cannot be missed by an in-progress pause or rate edit.
    PERFORM pg_advisory_xact_lock(1634828657,7);
    SELECT l.quota_keys INTO STRICT keys FROM aq.lane AS l WHERE l.lane_id = p_lane FOR NO KEY UPDATE;
    INSERT INTO aq.lane_reserve(lane_id, block_size, quota_keys) VALUES(p_lane, p_block_size, keys)
    ON CONFLICT (lane_id) DO UPDATE SET block_size = excluded.block_size,
        quota_keys = excluded.quota_keys, remaining = 0, valid_from = NULL, valid_until = NULL, retry_at = NULL
    WHERE aq.lane_reserve.block_size <> excluded.block_size OR aq.lane_reserve.quota_keys <> excluded.quota_keys;
END
$$;

-- Returns no rows for an unconfigured lane. Both queue modes lock their
-- candidate first and use the same reservation accounting in this transaction.
CREATE OR REPLACE FUNCTION aq._reserve_one(p_lane bigint, expiry timestamptz)
RETURNS TABLE(allowed boolean, retry_at timestamptz, admitted_at timestamptz)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    s aq.lane_reserve%ROWTYPE;
    t timestamptz;
    n integer;
    next_time timestamptz;
BEGIN
    SELECT r.* INTO s FROM aq.lane_reserve AS r WHERE r.lane_id = p_lane FOR NO KEY UPDATE;
    IF NOT FOUND THEN RETURN; END IF;
    t := clock_timestamp();
    admitted_at := t;
    allowed := false;
    IF expiry <= t THEN RETURN NEXT; RETURN; END IF;

    IF cardinality(s.quota_keys) = 0 THEN
        allowed := true;
    ELSIF s.remaining > 0 AND t >= s.valid_from AND t < s.valid_until THEN
        -- A live reservation never needs a global quota read. Check the TTL
        -- after the row lock, even on a cache hit.
        UPDATE aq.lane_reserve SET remaining = s.remaining - 1 WHERE lane_id = p_lane;
        allowed := true;
    ELSIF t < s.retry_at THEN
        -- A partial grant may have supplied the last permits of a long
        -- window. A shorter window expiring cannot replenish that budget.
        IF s.remaining > 0 AND t >= s.valid_until THEN
            UPDATE aq.lane_reserve SET remaining = 0 WHERE lane_id = p_lane;
        END IF;
        retry_at := s.retry_at;
    ELSE
        PERFORM aq.lock_quota_keys(s.quota_keys);
        t := clock_timestamp();
        admitted_at := t;
        IF expiry <= t THEN RETURN NEXT; RETURN; END IF;
        SELECT q.granted, q.retry_at INTO STRICT n, next_time
        FROM aq._take_locked_quota_at(s.quota_keys, s.block_size, t) AS q;
        IF n = 0 THEN
            UPDATE aq.lane_reserve SET remaining = 0, valid_from = NULL,
                valid_until = NULL, retry_at = next_time WHERE lane_id = p_lane;
            retry_at := next_time;
        ELSE
            -- The first permit is spent at the same instant used for TTL and
            -- quota. Remaining permits are valid only in the intersection.
            SELECT max(q.window_start), min(q.window_start + make_interval(secs => q.window_seconds))
            INTO s.valid_from, s.valid_until FROM aq.quota AS q WHERE q.quota_key = ANY(s.quota_keys);
            UPDATE aq.lane_reserve SET remaining = n - 1, valid_from = s.valid_from,
                valid_until = s.valid_until, retry_at = next_time WHERE lane_id = p_lane;
            allowed := true;
        END IF;
    END IF;
    RETURN NEXT;
END
$$;

REVOKE ALL ON FUNCTION aq._reserve_one(bigint,timestamptz) FROM PUBLIC;

CREATE OR REPLACE FUNCTION aq.claim_reserved(p_lane bigint, p_lease interval DEFAULT interval '30 seconds')
RETURNS TABLE(job_id bigint, generation bigint, payload text, expires_at timestamptz, lease_until timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    id bigint;
    expiry timestamptz;
    t timestamptz := clock_timestamp();
    allowed boolean;
    next_time timestamptz;
BEGIN
    IF p_lease IS NULL THEN RAISE EXCEPTION 'lease is required' USING ERRCODE = '22023'; END IF;
    PERFORM aq._deadline(t, p_lease);
    SELECT j.job_id, j.expires_at INTO id, expiry FROM aq.job AS j
    WHERE NOT j.hibernated AND j.lane_id = p_lane AND j.visible_at <= t AND (j.expires_at IS NULL OR j.expires_at > t)
    ORDER BY j.visible_at, j.job_id LIMIT 1 FOR UPDATE SKIP LOCKED;
    IF NOT FOUND THEN RETURN; END IF;

    SELECT r.allowed, r.retry_at, r.admitted_at INTO STRICT allowed, next_time, t
    FROM aq._reserve_one(p_lane, expiry) AS r;
    IF NOT allowed THEN
        IF next_time IS NOT NULL THEN
            UPDATE aq.job AS j SET visible_at = next_time
            WHERE j.lane_id = p_lane AND j.job_id = id AND NOT (SELECT aq._has_groups(p_lane));
        END IF;
        RETURN;
    END IF;
    RETURN QUERY UPDATE aq.job AS j SET visible_at = aq._deadline(t, p_lease), generation = j.generation + 1
    WHERE j.lane_id = p_lane AND j.job_id = id
    RETURNING j.job_id, j.generation, j.payload, j.expires_at, j.visible_at;
END
$$;

REVOKE ALL ON TABLE aq.lane_reserve FROM PUBLIC;
REVOKE ALL ON FUNCTION aq._reset_reserve(), aq.configure_reserve(bigint,integer),
    aq.claim_reserved(bigint,interval) FROM PUBLIC;
-- One completed job per ACK, and at most one next job. Install after reserve.sql.

CREATE OR REPLACE FUNCTION aq.ack_and_claim(
    p_lane bigint,
    p_done_id bigint,
    p_done_generation bigint,
    p_lease interval DEFAULT interval '30 seconds'
) RETURNS TABLE(
    acknowledged boolean,
    job_id bigint,
    generation bigint,
    payload text,
    expires_at timestamptz,
    lease_until timestamptz
) LANGUAGE plpgsql SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF p_lane IS NULL OR p_done_id IS NULL OR p_done_generation IS NULL THEN
        RAISE EXCEPTION 'lane and previously issued job ID and generation are required'
            USING ERRCODE = '22023';
    END IF;

    acknowledged := aq.ack(p_lane, p_done_id, p_done_generation);
    IF acknowledged THEN
        -- Both changes commit together. A replay of an already committed call
        -- must not claim a second item. An unseen lease can expire and be reissued.
        SELECT c.job_id, c.generation, c.payload, c.expires_at, c.lease_until
        INTO job_id, generation, payload, expires_at, lease_until
        FROM aq.claim(p_lane, 1, p_lease) AS c;
    END IF;
    RETURN NEXT;
END
$$;

REVOKE ALL ON FUNCTION aq.ack_and_claim(bigint, bigint, bigint, interval) FROM PUBLIC;

CREATE OR REPLACE FUNCTION aq.ack_and_claim_reserved(
    p_lane bigint,
    p_done_id bigint,
    p_done_generation bigint,
    p_lease interval DEFAULT interval '30 seconds'
) RETURNS TABLE(
    acknowledged boolean,
    job_id bigint,
    generation bigint,
    payload text,
    expires_at timestamptz,
    lease_until timestamptz
) LANGUAGE plpgsql SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF p_lane IS NULL OR p_done_id IS NULL OR p_done_generation IS NULL THEN
        RAISE EXCEPTION 'lane and previously issued job ID and generation are required'
            USING ERRCODE = '22023';
    END IF;

    acknowledged := aq.ack(p_lane, p_done_id, p_done_generation);
    IF acknowledged THEN
        SELECT c.job_id, c.generation, c.payload, c.expires_at, c.lease_until
        INTO job_id, generation, payload, expires_at, lease_until
        FROM aq.claim_reserved(p_lane, p_lease) AS c;
    END IF;
    RETURN NEXT;
END
$$;

REVOKE ALL ON FUNCTION aq.ack_and_claim_reserved(bigint, bigint, bigint, interval) FROM PUBLIC;
-- Payloads only. UUID ownership, dispatch and terminal states outlive a partition.

CREATE TABLE IF NOT EXISTS aq.ttl_payload (
    expires_at timestamptz NOT NULL,
    id uuid NOT NULL,
    is_block boolean NOT NULL,
    payload text,
    bodies bytea[],
    PRIMARY KEY (expires_at,id,is_block),
    CHECK (CASE WHEN is_block THEN payload IS NULL AND bodies IS NOT NULL
                ELSE payload IS NOT NULL AND bodies IS NULL END)
) PARTITION BY RANGE (expires_at);
ALTER TABLE aq.ttl_payload ALTER COLUMN bodies SET STORAGE EXTERNAL;

CREATE TABLE IF NOT EXISTS aq.ttl_hour (
    starts_at timestamptz PRIMARY KEY,
    part regclass NOT NULL UNIQUE,
    CHECK (starts_at = date_trunc('hour', starts_at, 'UTC'))
);

-- No DDL on a producer or worker connection. Preserve arbitrary TTLs and
-- uninterrupted publication during a scheduler outage using inline storage.
CREATE OR REPLACE FUNCTION aq._uses_hour(p_expires timestamptz) RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog,pg_temp AS $$
    SELECT CASE WHEN p_expires IS NULL THEN false ELSE EXISTS (
        SELECT FROM aq.ttl_hour h WHERE h.starts_at = date_trunc('hour', p_expires, 'UTC')
    ) END
$$;

-- Prepare an empty table and attach it under a weaker parent lock than
-- CREATE TABLE ... PARTITION OF. This is a trusted administrative operation.
CREATE OR REPLACE FUNCTION aq.prepare_ttl_hours(
    p_start timestamptz DEFAULT clock_timestamp(), p_hours integer DEFAULT 6
) RETURNS integer LANGUAGE plpgsql SET search_path = pg_catalog,pg_temp SET TimeZone = 'UTC' AS $$
DECLARE
    lo timestamptz;
    hi timestamptz;
    tab text;
    made integer := 0;
BEGIN
    IF p_start IS NULL OR NOT isfinite(p_start) OR p_hours IS NULL OR p_hours NOT BETWEEN 1 AND 168 THEN
        RAISE EXCEPTION 'finite start and 1..168 hours required' USING ERRCODE='22023';
    END IF;
    PERFORM pg_advisory_xact_lock(170525, 101);
    lo := date_trunc('hour',p_start);
    FOR n IN 1..p_hours LOOP
        hi := lo + interval '1 hour';
        IF NOT EXISTS (SELECT FROM aq.ttl_hour WHERE starts_at=lo) THEN
            tab := 'payload_h' || (extract(epoch FROM lo)::bigint / 3600)::text;
            EXECUTE format('CREATE TABLE aq.%I (LIKE aq.ttl_payload INCLUDING ALL, CHECK (expires_at >= %L AND expires_at < %L))', tab,lo,hi);
            EXECUTE format('ALTER TABLE aq.ttl_payload ATTACH PARTITION aq.%I FOR VALUES FROM (%L) TO (%L)',tab,lo,hi);
            EXECUTE format('REVOKE ALL ON TABLE aq.%I FROM PUBLIC',tab);
            INSERT INTO aq.ttl_hour VALUES (lo,format('aq.%I',tab)::regclass);
            made := made+1;
        END IF;
        lo := hi;
    END LOOP;
    RETURN made;
END
$$;
REVOKE ALL ON TABLE aq.ttl_payload,aq.ttl_hour FROM PUBLIC;
REVOKE ALL ON FUNCTION aq._uses_hour(timestamptz), aq.prepare_ttl_hours(timestamptz,integer) FROM PUBLIC;
SELECT aq.prepare_ttl_hours();
-- Dedicated at-most-once dispatch. Install after reserve.sql under the same owner.
-- A producer supplies one stable UUID for each logical action across all lanes.
-- A worker starts work only after it has confirmed the receive transaction committed.

CREATE TABLE IF NOT EXISTS aq.once_job (
    event_id uuid PRIMARY KEY,
    lane_id bigint NOT NULL REFERENCES aq.lane,
    payload text,
    payload_hash bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    expires_at timestamptz,
    issued_at timestamptz,
    receipt uuid,
    ack_due_at timestamptz,
    acked_at timestamptz,
    failed_at timestamptz,
    error_text text,
    CHECK ((receipt IS NULL) = (issued_at IS NULL)),
    CHECK ((receipt IS NULL) = (ack_due_at IS NULL)),
    CHECK (receipt IS NOT NULL OR (acked_at IS NULL AND failed_at IS NULL)),
    CHECK (acked_at IS NULL OR failed_at IS NULL),
    hourly boolean NOT NULL DEFAULT false,
    trimmed boolean NOT NULL DEFAULT false,
    CONSTRAINT once_body_location CHECK ((payload IS NULL) = (hourly OR trimmed OR acked_at IS NOT NULL))
);

-- Upgrade the original inline-only layout without rewriting existing messages.
ALTER TABLE aq.once_job ADD COLUMN IF NOT EXISTS hourly boolean NOT NULL DEFAULT false,
                        ADD COLUMN IF NOT EXISTS trimmed boolean NOT NULL DEFAULT false;
DO $$
DECLARE old_check name;
BEGIN
    IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid='aq.once_job'::regclass AND conname='once_body_location') THEN
        SELECT conname INTO STRICT old_check FROM pg_constraint
        WHERE conrelid='aq.once_job'::regclass AND contype='c'
        AND pg_get_constraintdef(oid) LIKE '%(payload IS NULL) = (acked_at IS NOT NULL)%';
        EXECUTE format('ALTER TABLE aq.once_job DROP CONSTRAINT %I',old_check);
        ALTER TABLE aq.once_job ADD CONSTRAINT once_body_location
            CHECK ((payload IS NULL) = (hourly OR trimmed OR acked_at IS NOT NULL)) NOT VALID;
    END IF;
END
$$;
CREATE INDEX IF NOT EXISTS once_inline_due ON aq.once_job(expires_at)
    WHERE NOT hourly AND NOT trimmed AND receipt IS NULL AND expires_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS once_preserve ON aq.once_job (expires_at)
    WHERE hourly AND receipt IS NOT NULL AND acked_at IS NULL;

-- Earliest expiry first, then creation time. Expired jobs stay available to
-- operators without adding an ever-growing expired prefix to the worker scan.
ALTER TABLE aq.once_job ADD COLUMN IF NOT EXISTS hibernated boolean NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS once_job_sleeping ON aq.once_job(lane_id) WHERE hibernated;
CREATE INDEX IF NOT EXISTS once_ready ON aq.once_job
    (lane_id, coalesce(expires_at, 'infinity'::timestamptz), created_at, event_id)
    WHERE receipt IS NULL AND NOT hibernated;
CREATE INDEX IF NOT EXISTS once_timeout ON aq.once_job (ack_due_at, lane_id)
    WHERE receipt IS NOT NULL AND acked_at IS NULL AND failed_at IS NULL;
CREATE INDEX IF NOT EXISTS once_expiry ON aq.once_job (expires_at, lane_id)
    WHERE receipt IS NULL AND expires_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS once_failure ON aq.once_job (failed_at, lane_id) WHERE failed_at IS NOT NULL;

-- The durable row itself is the dead letter. There is no interval between
-- two queues, scheduled sweep, or opportunity for an expired receipt to retry.
-- Never expose the worker's ACK capability in the operator view.
CREATE OR REPLACE VIEW aq.once_dlq AS
    SELECT j.lane_id, j.event_id, coalesce(j.payload,d.payload) AS payload, j.created_at, j.expires_at, j.issued_at,
           j.ack_due_at, j.error_text, j.ack_due_at AS dead_at, 'ack_timeout'::text AS reason
    FROM aq.once_job AS j
    LEFT JOIN aq.ttl_payload AS d ON j.hourly AND d.expires_at=j.expires_at AND d.id=j.event_id AND NOT d.is_block
    WHERE j.receipt IS NOT NULL AND j.acked_at IS NULL AND j.failed_at IS NULL
      AND j.ack_due_at <= statement_timestamp()
    UNION ALL
    SELECT j.lane_id, j.event_id, coalesce(j.payload,d.payload) AS payload, j.created_at, j.expires_at, j.issued_at,
           j.ack_due_at, j.error_text, j.failed_at, 'failed'
    FROM aq.once_job AS j
    LEFT JOIN aq.ttl_payload AS d ON j.hourly AND d.expires_at=j.expires_at AND d.id=j.event_id AND NOT d.is_block
    WHERE j.failed_at IS NOT NULL
    UNION ALL
    SELECT j.lane_id,j.event_id,j.payload,j.created_at,j.expires_at,j.issued_at,
           j.ack_due_at,j.error_text,j.expires_at,'expired'
    FROM aq.once_job j
    WHERE NOT j.hourly AND NOT j.trimmed AND j.receipt IS NULL AND j.expires_at <= statement_timestamp()
    UNION ALL
    SELECT j.lane_id,j.event_id,d.payload,j.created_at,j.expires_at,j.issued_at,
           j.ack_due_at,j.error_text,j.expires_at,'expired'
    FROM aq.once_job j
    JOIN aq.ttl_payload d ON d.expires_at=j.expires_at AND d.id=j.event_id AND NOT d.is_block
    WHERE j.hourly AND j.receipt IS NULL AND j.expires_at <= statement_timestamp()
      AND j.expires_at >= (SELECT min(h.starts_at) FROM aq.ttl_hour h);

-- Resolve placement and ingress in one executor call, once per request,
-- independent of item count. The lock fences STOPPED/DRAINING.
CREATE OR REPLACE FUNCTION aq._publish_flags(p_lane bigint,p_expiry timestamptz)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET plan_cache_mode=force_generic_plan AS $$
DECLARE cold boolean; accepting boolean; timed boolean;
BEGIN
    SELECT CASE WHEN l.hibernate THEN aq._still_cold(l.quota_keys) ELSE false END,l.accepting,EXISTS(SELECT FROM aq.ttl_hour h WHERE h.starts_at=date_trunc('hour',p_expiry,'UTC'))
    INTO cold,accepting,timed FROM aq.lane l WHERE l.lane_id=p_lane FOR KEY SHARE OF l;
    IF NOT accepting THEN
        RAISE EXCEPTION 'lane % is closed to publishing',p_lane USING ERRCODE='55000';
    END IF;
    -- Low bit selects hourly storage, second bit skips the ready index.
    RETURN coalesce(timed::integer,0) + 2*coalesce(cold::integer,0);
END
$$;
REVOKE ALL ON FUNCTION aq._publish_flags(bigint,timestamptz) FROM PUBLIC;

CREATE OR REPLACE FUNCTION aq.enqueue_once(
    p_lane bigint, p_event_id uuid, p_payload text, p_ttl interval DEFAULT NULL
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    expiry timestamptz := aq._deadline(statement_timestamp(),p_ttl);
    flags integer := aq._publish_flags(p_lane,expiry);
    timed boolean := (flags & 1)=1;
    cold boolean := (flags & 2)=2;
    fingerprint bytea := sha256(convert_to(p_payload, 'UTF8'));
BEGIN
    IF p_lane IS NULL OR p_event_id IS NULL OR p_payload IS NULL THEN
        RAISE EXCEPTION 'lane, event ID and payload required' USING ERRCODE = '22023';
    END IF;
    INSERT INTO aq.once_job (hibernated,event_id, lane_id, payload, payload_hash, expires_at, hourly)
    VALUES (cold,p_event_id,p_lane,CASE WHEN NOT timed THEN p_payload END,fingerprint,expiry,timed)
    ON CONFLICT (event_id) DO NOTHING;
    IF FOUND THEN
        IF timed THEN
            INSERT INTO aq.ttl_payload(expires_at,id,is_block,payload) VALUES (expiry,p_event_id,false,p_payload);
        END IF;
        RETURN true;
    END IF;

    -- A new command sees the winner of a concurrent insert at READ COMMITTED.
    -- A matching replay never changes the original TTL or any dispatch state.
    IF NOT EXISTS (
        SELECT FROM aq.once_job AS j
        WHERE j.event_id = p_event_id AND j.lane_id = p_lane AND j.payload_hash = fingerprint
    ) THEN
        RAISE EXCEPTION 'event ID reused with a different lane or payload' USING ERRCODE = '22023';
    END IF;
    RETURN false;
END
$$;

CREATE OR REPLACE FUNCTION aq._missing_body() RETURNS text
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'missing hourly queue payload, dispatch rolled back' USING ERRCODE='40001';
END
$$;
REVOKE ALL ON FUNCTION aq._missing_body() FROM PUBLIC;

CREATE OR REPLACE FUNCTION aq.consume_once(
    p_lane bigint, p_timeout interval DEFAULT interval '15 minutes', p_limit integer DEFAULT 1
) RETURNS TABLE(event_id uuid, receipt uuid, payload text, expires_at timestamptz, ack_due_at timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    t timestamptz := clock_timestamp();
    candidate tid;
    expiry timestamptz;
    positions tid[];
    expirations timestamptz[];
    issued_count integer;
    quota_keys text[];
    allowed boolean;
    grant_count integer;
    deadline timestamptz;
BEGIN
    IF p_lane IS NULL OR p_timeout IS NULL OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'lane, positive timeout and limit of 1..10000 required' USING ERRCODE = '22023';
    END IF;
    PERFORM aq._deadline(t, p_timeout);

    IF p_limit = 1 THEN
        SELECT j.ctid, j.expires_at INTO candidate, expiry FROM ONLY aq.once_job AS j
        WHERE NOT j.hibernated AND j.lane_id = p_lane AND j.receipt IS NULL
          AND coalesce(j.expires_at, 'infinity'::timestamptz) > t
        ORDER BY coalesce(j.expires_at, 'infinity'::timestamptz), j.created_at, j.event_id
        LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
        IF NOT FOUND THEN RETURN; END IF;

        SELECT r.allowed, r.admitted_at INTO allowed, t FROM aq._reserve_one(p_lane, expiry) AS r;
        IF FOUND THEN
            IF NOT allowed THEN RETURN; END IF;
        ELSE
            SELECT l.quota_keys INTO STRICT quota_keys FROM aq.lane AS l WHERE l.lane_id = p_lane FOR KEY SHARE OF l;
            PERFORM aq.lock_quota_keys(quota_keys);
            t := clock_timestamp();
            IF expiry <= t THEN RETURN; END IF;
            IF cardinality(quota_keys) > 0 THEN
                SELECT q.granted INTO STRICT grant_count FROM aq._take_locked_quota_at(quota_keys, 1, t) AS q;
                IF grant_count = 0 THEN RETURN; END IF;
            END IF;
        END IF;
        deadline := aq._deadline(t, p_timeout);
        RETURN QUERY
        UPDATE ONLY aq.once_job AS j SET receipt = gen_random_uuid(), issued_at = t, ack_due_at = deadline
        WHERE j.ctid = candidate AND j.receipt IS NULL
        RETURNING j.event_id, j.receipt,
          CASE WHEN j.hourly THEN coalesce((SELECT d.payload FROM aq.ttl_payload AS d
              WHERE d.expires_at=j.expires_at AND d.id=j.event_id AND NOT d.is_block),aq._missing_body())
          ELSE j.payload END, j.expires_at, j.ack_due_at;
        RETURN;
    END IF;

    -- Each item receives a separate receipt. Debit the common dimensions once
    -- for the admitted subset. A concurrent single worker owns its own reserves.
    -- Hold all candidates until commit. Their physical addresses remain
    -- stable under these row locks, so neither the TTL check nor the UPDATE
    -- needs to join the input IDs back to a growing receipt history.
    SELECT array_agg(c.pos ORDER BY c.expires_at, c.created_at, c.event_id),
           array_agg(c.expires_at ORDER BY c.expires_at, c.created_at, c.event_id)
    INTO positions, expirations
    FROM (
        SELECT j.ctid AS pos, j.event_id, j.expires_at, j.created_at FROM ONLY aq.once_job AS j
        WHERE NOT j.hibernated AND j.lane_id = p_lane AND j.receipt IS NULL
          AND coalesce(j.expires_at, 'infinity'::timestamptz) > t
        ORDER BY coalesce(j.expires_at, 'infinity'::timestamptz), j.created_at, j.event_id
        LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    ) AS c;
    IF positions IS NULL THEN RETURN; END IF;
    SELECT l.quota_keys INTO STRICT quota_keys FROM aq.lane AS l WHERE l.lane_id = p_lane FOR KEY SHARE OF l;
    PERFORM aq.lock_quota_keys(quota_keys);
    t := clock_timestamp();
    -- Recheck time after waiting for shared quota rows. TTLs are sorted
    -- earliest first, NULLs last, so only an expired prefix can be skipped.
    IF expirations[1] <= t THEN
        SELECT array_agg(u.pos ORDER BY u.ord) INTO positions
        FROM unnest(positions, expirations) WITH ORDINALITY AS u(pos, expiry, ord)
        WHERE u.expiry IS NULL OR u.expiry > t;
        IF positions IS NULL THEN RETURN; END IF;
    END IF;

    SELECT q.granted INTO STRICT grant_count
    FROM aq._take_locked_quota_at(quota_keys, cardinality(positions), t) AS q;
    IF grant_count = 0 THEN RETURN; END IF;
    deadline := aq._deadline(t, p_timeout);
    RETURN QUERY
    UPDATE ONLY aq.once_job AS j SET receipt = gen_random_uuid(), issued_at = t, ack_due_at = deadline
    WHERE j.ctid = ANY(positions[1:grant_count])
    RETURNING j.event_id, j.receipt,
          CASE WHEN j.hourly THEN coalesce((SELECT d.payload FROM aq.ttl_payload AS d
              WHERE d.expires_at=j.expires_at AND d.id=j.event_id AND NOT d.is_block),aq._missing_body())
          ELSE j.payload END, j.expires_at, j.ack_due_at;
    GET DIAGNOSTICS issued_count = ROW_COUNT;
    IF issued_count <> grant_count THEN
        RAISE EXCEPTION 'lost a locked dispatch row' USING ERRCODE = '40001';
    END IF;
END
$$;

-- Terminal outcomes are mutually exclusive. A late ACK resolves an unconfirmed
-- dispatch. Its receipt remains available for retries after a lost ACK response.
CREATE OR REPLACE FUNCTION aq.ack_once(p_event_id uuid, p_receipt uuid)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    UPDATE aq.once_job AS j SET acked_at = clock_timestamp(), payload = NULL
    WHERE j.event_id = p_event_id AND j.receipt = p_receipt
      AND j.failed_at IS NULL AND j.acked_at IS NULL;
    IF FOUND THEN RETURN true; END IF;
    RETURN EXISTS (SELECT FROM aq.once_job AS j WHERE j.event_id = p_event_id
                   AND j.receipt = p_receipt AND j.acked_at IS NOT NULL);
END
$$;

CREATE OR REPLACE FUNCTION aq.fail_once(p_event_id uuid, p_receipt uuid, p_error text)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF p_error IS NULL OR btrim(p_error) = '' THEN
        RAISE EXCEPTION 'failure description required' USING ERRCODE = '22023';
    END IF;
    UPDATE aq.once_job AS j SET failed_at = clock_timestamp(), error_text = p_error
    WHERE j.event_id = p_event_id AND j.receipt = p_receipt
      AND j.failed_at IS NULL AND j.acked_at IS NULL;
    IF FOUND THEN RETURN true; END IF;
    RETURN EXISTS (SELECT FROM aq.once_job AS j WHERE j.event_id = p_event_id
                   AND j.receipt = p_receipt AND j.failed_at IS NOT NULL AND j.error_text = p_error);
END
$$;

REVOKE ALL ON TABLE aq.once_job, aq.once_dlq FROM PUBLIC;
REVOKE ALL ON FUNCTION aq.enqueue_once(bigint,uuid,text,interval),
    aq.consume_once(bigint,interval,integer), aq.ack_once(uuid,uuid),
    aq.fail_once(uuid,uuid,text) FROM PUBLIC;
-- Install after once.sql. Each event retains its own identity, receipt and deadline.

CREATE OR REPLACE FUNCTION aq.enqueue_once_batch(
    p_lane bigint, p_event_ids uuid[], p_payloads text[], p_ttl interval DEFAULT NULL
) RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    expires timestamptz := aq._deadline(statement_timestamp(), p_ttl);
    flags integer := aq._publish_flags(p_lane,expires);
    timed boolean := (flags & 1)=1;
    cold boolean := (flags & 2)=2;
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

    -- Take unique index entries in the same order across overlapping requests.
    IF timed THEN
        BEGIN
            INSERT INTO aq.once_job(hibernated,event_id,lane_id,payload_hash,expires_at,hourly)
            SELECT cold,id,p_lane,sha256(convert_to(body,'UTF8')),expires,true
            FROM unnest(p_event_ids,p_payloads) AS i(id,body) ORDER BY id;
            INSERT INTO aq.ttl_payload(expires_at,id,is_block,payload)
            SELECT expires,id,false,body FROM unnest(p_event_ids,p_payloads) AS i(id,body);
            RETURN cardinality(p_event_ids);
        EXCEPTION WHEN unique_violation THEN
            WITH input AS MATERIALIZED (
                SELECT i.id, i.body FROM unnest(p_event_ids,p_payloads) AS i(id,body)
                ORDER BY i.id
            ), added AS (
                INSERT INTO aq.once_job(hibernated,event_id,lane_id,payload_hash,expires_at,hourly)
                SELECT cold,id,p_lane,sha256(convert_to(body,'UTF8')),expires,true FROM input ORDER BY id
                ON CONFLICT (event_id) DO NOTHING
                RETURNING event_id
            )
            INSERT INTO aq.ttl_payload(expires_at,id,is_block,payload)
            SELECT DISTINCT ON (a.event_id) expires,a.event_id,false,i.body
            FROM added a JOIN input i ON i.id=a.event_id ORDER BY a.event_id;
            GET DIAGNOSTICS inserted = ROW_COUNT;
        END;
    ELSE
        INSERT INTO aq.once_job (hibernated,event_id, lane_id, payload, payload_hash, expires_at)
        SELECT cold,i.id, p_lane, i.body, sha256(convert_to(i.body, 'UTF8')), expires
        FROM unnest(p_event_ids, p_payloads) AS i(id, body)
        ORDER BY i.id
        ON CONFLICT (event_id) DO NOTHING;
        GET DIAGNOSTICS inserted = ROW_COUNT;
    END IF;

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
    RETURN inserted;
END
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
-- Install after once.sql. Each transaction acknowledges at most one event
-- and issues at most one new receipt. Use a short READ COMMITTED transaction.

CREATE OR REPLACE FUNCTION aq.ack_and_consume_once(
    p_lane bigint,
    p_done_id uuid,
    p_receipt uuid,
    p_timeout interval DEFAULT interval '15 minutes'
) RETURNS TABLE(
    acknowledged boolean,
    event_id uuid,
    receipt uuid,
    payload text,
    expires_at timestamptz,
    ack_due_at timestamptz
) LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF p_lane IS NULL OR (p_done_id IS NULL) <> (p_receipt IS NULL) THEN
        RAISE EXCEPTION 'provide a lane and either both or neither of event ID and receipt'
            USING ERRCODE = '22023';
    END IF;

    acknowledged := false;
    IF p_done_id IS NOT NULL THEN
        -- Only the transition to success authorizes a new receive. The normal
        -- ack_once also returns true on retries and cannot signal this transition.
        UPDATE aq.once_job AS j SET acked_at = clock_timestamp(), payload = NULL
        WHERE j.event_id = p_done_id AND j.lane_id = p_lane AND j.receipt = p_receipt
          AND j.acked_at IS NULL AND j.failed_at IS NULL;
        IF NOT FOUND THEN
            acknowledged := EXISTS (
                SELECT FROM aq.once_job AS j
                WHERE j.event_id = p_done_id AND j.lane_id = p_lane
                  AND j.receipt = p_receipt AND j.acked_at IS NOT NULL
            );
            RETURN NEXT;
            RETURN;
        END IF;
        acknowledged := true;
    END IF;

    -- If this receive fails, the preceding ACK also rolls back. A committed
    -- but unseen receipt becomes a DLQ entry at its original deadline.
    SELECT c.event_id, c.receipt, c.payload, c.expires_at, c.ack_due_at
    INTO event_id, receipt, payload, expires_at, ack_due_at
    FROM aq.consume_once(p_lane, p_timeout, 1) AS c;
    RETURN NEXT;
END
$$;

REVOKE ALL ON FUNCTION aq.ack_and_consume_once(bigint, uuid, uuid, interval) FROM PUBLIC;
-- Body storage is immutable until DROP. The small block / receipt ledger is
-- separate so a dispatch never rewrites an array or changes its partition key.

CREATE TABLE IF NOT EXISTS aq.schedule_payload (
    scheduled_at timestamptz NOT NULL,
    block_id uuid NOT NULL,
    bodies bytea[] NOT NULL,
    PRIMARY KEY (scheduled_at,block_id)
) PARTITION BY RANGE (scheduled_at);
ALTER TABLE aq.schedule_payload ALTER COLUMN bodies SET STORAGE EXTERNAL;
CREATE TABLE IF NOT EXISTS aq.schedule_hour (
    starts_at timestamptz PRIMARY KEY,
    part regclass NOT NULL UNIQUE,
    CHECK (starts_at = date_trunc('hour', starts_at, 'UTC'))
);

CREATE OR REPLACE FUNCTION aq.prepare_schedule_hours(
    p_start timestamptz DEFAULT clock_timestamp(), p_hours integer DEFAULT 6
) RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' AS $$
DECLARE
    lo timestamptz;
    hi timestamptz;
    tab text;
    made integer := 0;
BEGIN
    IF p_start IS NULL OR NOT isfinite(p_start) OR p_hours IS NULL OR p_hours NOT BETWEEN 1 AND 168 THEN
        RAISE EXCEPTION 'finite start and 1..168 hours required' USING ERRCODE='22023';
    END IF;
    PERFORM pg_advisory_xact_lock(170525,102);
    lo := date_trunc('hour',p_start);
    FOR n IN 1..p_hours LOOP
        hi := lo+interval '1 hour';
        IF NOT EXISTS (SELECT FROM aq.schedule_hour WHERE starts_at=lo) THEN
            tab := 'scheduled_h' || (extract(epoch FROM lo)::bigint / 3600)::text;
            EXECUTE format('CREATE TABLE aq.%I (LIKE aq.schedule_payload INCLUDING ALL, CHECK (scheduled_at >= %L AND scheduled_at < %L))',tab,lo,hi);
            EXECUTE format('ALTER TABLE aq.schedule_payload ATTACH PARTITION aq.%I FOR VALUES FROM (%L) TO (%L)',tab,lo,hi);
            EXECUTE format('REVOKE ALL ON TABLE aq.%I FROM PUBLIC',tab);
            INSERT INTO aq.schedule_hour VALUES (lo,format('aq.%I',tab)::regclass);
            made := made+1;
        END IF;
        lo := hi;
    END LOOP;
    RETURN made;
END
$$;
REVOKE ALL ON TABLE aq.schedule_payload,aq.schedule_hour FROM PUBLIC;
REVOKE ALL ON FUNCTION aq.prepare_schedule_hours(timestamptz,integer) FROM PUBLIC;
SELECT aq.prepare_schedule_hours();
-- At-most-once blocks. The producer fixes (block_id, zero-based offset) before
-- the first send. Never change the membership of an already submitted block.

CREATE TABLE IF NOT EXISTS aq.once_block (
    block_id uuid PRIMARY KEY,
    lane_id bigint NOT NULL REFERENCES aq.lane,
    item_count integer NOT NULL CHECK (item_count BETWEEN 1 AND 1000),
    buffered boolean NOT NULL DEFAULT false,
    payload_hash bytea,
    CHECK ((payload_hash IS NULL) = buffered),
    created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    expires_at timestamptz,
    next_offset integer NOT NULL DEFAULT 0,
    ack_count integer NOT NULL DEFAULT 0,
    CHECK (0 <= ack_count AND ack_count <= next_offset AND next_offset <= item_count)
);

ALTER TABLE aq.once_block ADD COLUMN IF NOT EXISTS hourly boolean NOT NULL DEFAULT false,
                          ADD COLUMN IF NOT EXISTS trimmed boolean NOT NULL DEFAULT false,
                          ADD COLUMN IF NOT EXISTS scheduled_at timestamptz,
                          ADD COLUMN IF NOT EXISTS schedule_shard smallint,
                          ADD COLUMN IF NOT EXISTS schedule_expired boolean NOT NULL DEFAULT false;
-- Keep the immediate poll independent of the number of future reservations.
-- Name the new index separately so upgrades cannot silently keep the old predicate.
ALTER TABLE aq.once_block ADD COLUMN IF NOT EXISTS hibernated boolean NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS once_block_sleeping ON aq.once_block(lane_id) WHERE hibernated;
CREATE INDEX IF NOT EXISTS block_immediate ON aq.once_block
    (lane_id,buffered,coalesce(expires_at,'infinity'::timestamptz),created_at,block_id)
    WHERE scheduled_at IS NULL AND next_offset < item_count AND NOT hibernated;
DROP INDEX IF EXISTS aq.block_ready;
CREATE INDEX IF NOT EXISTS block_immediate_inline_due ON aq.once_block(expires_at)
    WHERE scheduled_at IS NULL AND NOT hourly AND NOT trimmed AND next_offset < item_count AND expires_at IS NOT NULL;
DROP INDEX IF EXISTS aq.block_inline_due;
CREATE INDEX IF NOT EXISTS block_preserve ON aq.once_block(expires_at)
    WHERE hourly AND ack_count < next_offset;
CREATE INDEX IF NOT EXISTS block_immediate_expiry ON aq.once_block (expires_at)
    WHERE scheduled_at IS NULL AND next_offset < item_count AND expires_at IS NOT NULL;
DROP INDEX IF EXISTS aq.block_expiry;

-- Keep the array immutable and out of the small, frequently updated state row.
CREATE TABLE IF NOT EXISTS aq.block_body (
    block_id uuid PRIMARY KEY REFERENCES aq.once_block,
    bodies bytea[] NOT NULL
);
ALTER TABLE aq.block_body ALTER COLUMN bodies SET STORAGE EXTERNAL;

CREATE TABLE IF NOT EXISTS aq.block_issue (
    block_id uuid NOT NULL REFERENCES aq.once_block,
    first_offset integer NOT NULL CHECK (first_offset >= 0),
    item_count integer NOT NULL CHECK (item_count BETWEEN 1 AND 1000),
    receipt uuid NOT NULL,
    issued_at timestamptz NOT NULL,
    ack_due_at timestamptz NOT NULL,
    acked bit varying NOT NULL,
    failures integer NOT NULL DEFAULT 0,
    closed boolean NOT NULL DEFAULT false,
    PRIMARY KEY (block_id, first_offset),
    CHECK (bit_length(acked) = item_count),
    CHECK (failures BETWEEN 0 AND item_count)
) WITH (fillfactor = 75);
CREATE INDEX IF NOT EXISTS block_waiting ON aq.block_issue (ack_due_at) WHERE NOT closed;

CREATE TABLE IF NOT EXISTS aq.block_error (
    block_id uuid NOT NULL,
    first_offset integer NOT NULL,
    item_offset integer NOT NULL,
    error_text text NOT NULL,
    failed_at timestamptz NOT NULL,
    PRIMARY KEY (block_id, item_offset),
    FOREIGN KEY (block_id, first_offset) REFERENCES aq.block_issue
);

CREATE OR REPLACE FUNCTION aq.enqueue_block(
    p_lane bigint, p_block_id uuid, p_bodies bytea[], p_ttl interval DEFAULT NULL
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    expiry timestamptz := aq._deadline(statement_timestamp(), p_ttl);
    flags integer := aq._publish_flags(p_lane,expiry);
    timed boolean := (flags & 1)=1;
    cold boolean := (flags & 2)=2;
    fingerprint bytea;
BEGIN
    IF p_lane IS NULL OR p_block_id IS NULL OR p_bodies IS NULL
       OR cardinality(p_bodies) NOT BETWEEN 1 AND 1000
       OR array_ndims(p_bodies) <> 1 OR array_lower(p_bodies, 1) <> 1 THEN
        RAISE EXCEPTION 'expected lane, block ID and 1..1000 binary payloads' USING ERRCODE = '22023';
    END IF;
    IF array_position(p_bodies, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'null block payload' USING ERRCODE = '22023';
    END IF;
    -- array_send includes element lengths, so splitting identical bytes at
    -- different boundaries cannot masquerade as a retry.
    fingerprint := sha256(array_send(p_bodies));
    INSERT INTO aq.once_block(hibernated,block_id, lane_id, item_count, payload_hash, expires_at,hourly)
    VALUES (cold,p_block_id,p_lane,cardinality(p_bodies),fingerprint,expiry,timed)
    ON CONFLICT (block_id) DO NOTHING;
    IF FOUND THEN
        IF timed THEN
            INSERT INTO aq.ttl_payload(expires_at,id,is_block,bodies) VALUES (expiry,p_block_id,true,p_bodies);
        ELSE
            INSERT INTO aq.block_body VALUES (p_block_id,p_bodies);
        END IF;
        RETURN true;
    END IF;
    IF NOT EXISTS (SELECT FROM aq.once_block AS b WHERE b.block_id = p_block_id AND b.scheduled_at IS NULL
                   AND b.lane_id = p_lane AND b.payload_hash = fingerprint) THEN
        RAISE EXCEPTION 'block ID reused with different lane, order or contents' USING ERRCODE = '22023';
    END IF;
    RETURN false;
END
$$;

-- Buffered single submissions: the UUID ledger is independent of flush timing.
-- Its unique key survives a complete ACK and any later regrouping on retry.
CREATE TABLE IF NOT EXISTS aq.buffered_event (
    event_id uuid PRIMARY KEY,
    lane_id bigint NOT NULL,
    payload_hash bytea NOT NULL,
    block_id uuid NOT NULL,
    request_pos integer NOT NULL
);

ALTER TABLE aq.buffered_event ADD COLUMN IF NOT EXISTS scheduled_at timestamptz;

CREATE OR REPLACE FUNCTION aq.enqueue_buffered(
    p_lane bigint, p_ids uuid[], p_bodies bytea[], p_ttl interval DEFAULT NULL
) RETURNS integer[] LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    batch_id uuid := gen_random_uuid();
    positions integer[];
    fresh bytea[];
    expires timestamptz := aq._deadline(statement_timestamp(), p_ttl);
    flags integer := aq._publish_flags(p_lane,expires);
    timed boolean := (flags & 1)=1;
    cold boolean := (flags & 2)=2;
BEGIN
    IF p_lane IS NULL OR p_ids IS NULL OR p_bodies IS NULL
       OR cardinality(p_ids) NOT BETWEEN 1 AND 1000 OR cardinality(p_ids) <> cardinality(p_bodies)
       OR array_ndims(p_ids) <> 1 OR array_ndims(p_bodies) <> 1
       OR array_lower(p_ids,1) <> 1 OR array_lower(p_bodies,1) <> 1 THEN
        RAISE EXCEPTION 'expected lane and 1..1000 paired UUIDs and messages' USING ERRCODE = '22023';
    END IF;
    IF array_position(p_ids,NULL) IS NOT NULL OR array_position(p_bodies,NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'null item' USING ERRCODE = '22023';
    END IF;
    -- Most groups consist entirely of new UUIDs. A plain sorted INSERT
    -- avoids a speculative unique-index probe per event. On any collision
    -- PostgreSQL rolls back only this subtransaction; replay through the
    -- conflict-aware path, including repeated IDs in the same group.
    BEGIN
        INSERT INTO aq.buffered_event(event_id,lane_id,payload_hash,block_id,request_pos)
        SELECT i.id,p_lane,sha256(i.body),batch_id,i.ord
        FROM unnest(p_ids,p_bodies) WITH ORDINALITY AS i(id,body,ord)
        ORDER BY i.id,i.ord;
        positions := ARRAY(SELECT generate_series(1,cardinality(p_ids)));
    EXCEPTION WHEN unique_violation THEN
        WITH added AS (
            INSERT INTO aq.buffered_event(event_id, lane_id, payload_hash, block_id, request_pos)
            SELECT i.id, p_lane, sha256(i.body), batch_id, i.ord
            FROM unnest(p_ids,p_bodies) WITH ORDINALITY AS i(id,body,ord)
            ORDER BY i.id,i.ord
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id,request_pos
        )
        SELECT coalesce(array_agg(request_pos ORDER BY request_pos), ARRAY[]::integer[])
        INTO positions FROM added;

        IF cardinality(positions) < cardinality(p_ids) AND EXISTS (
            SELECT FROM unnest(p_ids,p_bodies) AS i(id,body)
            LEFT JOIN LATERAL (
                SELECT x.lane_id,x.payload_hash,x.scheduled_at FROM aq.buffered_event x WHERE x.event_id=i.id LIMIT 1
            ) AS e ON true
            WHERE e.scheduled_at IS NOT NULL OR e.lane_id IS DISTINCT FROM p_lane OR e.payload_hash IS DISTINCT FROM sha256(i.body)
        ) THEN
            RAISE EXCEPTION 'event UUID reused with a different lane or payload' USING ERRCODE = '22023';
        END IF;
    END;
    IF cardinality(positions) > 0 THEN
        IF cardinality(positions) = cardinality(p_ids) THEN
            fresh := ARRAY(SELECT uuid_send(v.id) || v.body FROM unnest(p_ids,p_bodies) AS v(id,body));
        ELSE
            fresh := ARRAY(SELECT uuid_send(v.id) || v.body
                           FROM unnest(p_ids,p_bodies) WITH ORDINALITY AS v(id,body,ord)
                           WHERE v.ord = ANY(positions) ORDER BY v.ord);
        END IF;
        INSERT INTO aq.once_block(hibernated,block_id,lane_id,item_count,buffered,payload_hash,expires_at,hourly)
        VALUES (cold,batch_id,p_lane,cardinality(fresh),true,NULL,expires,timed);
        IF timed THEN
            INSERT INTO aq.ttl_payload(expires_at,id,is_block,bodies) VALUES (expires,batch_id,true,fresh);
        ELSE
            INSERT INTO aq.block_body VALUES (batch_id,fresh);
        END IF;
    END IF;
    RETURN positions;
END
$$;


CREATE OR REPLACE FUNCTION aq._consume_block(
    p_lane bigint, p_limit integer, p_timeout interval, p_buffered boolean
) RETURNS TABLE(block_id uuid, first_offset integer, receipt uuid, item_count integer,
                data bytea, expires_at timestamptz, ack_due_at timestamptz)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    b aq.once_block%ROWTYPE;
    at_time timestamptz := clock_timestamp();
    keys text[];
    wanted integer;
    end_offset integer;
BEGIN
    IF p_lane IS NULL OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000 OR p_timeout IS NULL THEN
        RAISE EXCEPTION 'expected lane, limit of 1..1000 and timeout' USING ERRCODE = '22023';
    END IF;
    PERFORM aq._deadline(at_time, p_timeout);
    SELECT s.* INTO b FROM aq.once_block AS s
    WHERE NOT s.hibernated AND s.scheduled_at IS NULL AND s.lane_id = p_lane AND s.buffered = p_buffered AND s.next_offset < s.item_count
      AND coalesce(s.expires_at, 'infinity'::timestamptz) > at_time
    ORDER BY coalesce(s.expires_at, 'infinity'::timestamptz), s.created_at, s.block_id
    LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
    IF NOT FOUND THEN RETURN; END IF;

    SELECT l.quota_keys INTO STRICT keys FROM aq.lane AS l WHERE l.lane_id = p_lane FOR KEY SHARE OF l;
    IF cardinality(keys) > 0 THEN PERFORM aq.lock_quota_keys(keys); END IF;
    at_time := clock_timestamp();
    IF b.expires_at <= at_time THEN RETURN; END IF;
    wanted := least(p_limit, b.item_count - b.next_offset);
    SELECT q.granted INTO STRICT item_count FROM aq._take_locked_quota_at(keys, wanted, at_time) AS q;
    IF item_count = 0 THEN RETURN; END IF;

    block_id := b.block_id;
    first_offset := b.next_offset;
    receipt := gen_random_uuid();
    expires_at := b.expires_at;
    ack_due_at := aq._deadline(at_time, p_timeout);
    end_offset := first_offset + item_count;
    UPDATE aq.once_block AS s SET next_offset = end_offset
    WHERE s.block_id = b.block_id;
    INSERT INTO aq.block_issue(block_id, first_offset, item_count, receipt, issued_at, ack_due_at, acked)
    VALUES (block_id, first_offset, item_count, receipt, at_time, ack_due_at, repeat('0', item_count)::varbit);
    IF b.hourly THEN
        SELECT array_send(CASE WHEN item_count = b.item_count THEN d.bodies
                               ELSE d.bodies[first_offset+1:first_offset+item_count] END)
        INTO STRICT data FROM aq.ttl_payload AS d
        WHERE d.expires_at=b.expires_at AND d.id=b.block_id AND d.is_block;
    ELSE
        SELECT array_send(CASE WHEN item_count = b.item_count THEN d.bodies
                               ELSE d.bodies[first_offset+1:first_offset+item_count] END)
        INTO STRICT data FROM aq.block_body AS d WHERE d.block_id = b.block_id;
    END IF;
    RETURN NEXT;
END
$$;

CREATE OR REPLACE FUNCTION aq.consume_block(
    p_lane bigint, p_limit integer DEFAULT 1000, p_timeout interval DEFAULT interval '15 minutes'
) RETURNS TABLE(block_id uuid, first_offset integer, receipt uuid, item_count integer,
                data bytea, expires_at timestamptz, ack_due_at timestamptz)
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT * FROM aq._consume_block(p_lane, p_limit, p_timeout, false)
$$;

CREATE OR REPLACE FUNCTION aq.consume_buffered(
    p_lane bigint, p_limit integer DEFAULT 1000, p_timeout interval DEFAULT interval '15 minutes'
) RETURNS TABLE(block_id uuid, first_offset integer, receipt uuid, item_count integer,
                data bytea, expires_at timestamptz, ack_due_at timestamptz)
LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT * FROM aq._consume_block(p_lane, p_limit, p_timeout, true)
$$;

-- Serialize all terminal actions for a range on its one issue row.
-- NULL offset = whole-range success. Explicit failures can never be ACKed.
CREATE OR REPLACE FUNCTION aq._finish_block(
    p_id uuid, p_start integer, p_receipt uuid, p_offset integer, p_error text
) RETURNS boolean LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    issued aq.block_issue%ROWTYPE;
    relative_offset integer;
    added integer;
    complete boolean;
BEGIN
    SELECT i.* INTO issued FROM aq.block_issue AS i
    WHERE i.block_id = p_id AND i.first_offset = p_start AND i.receipt = p_receipt
    FOR NO KEY UPDATE;
    IF NOT FOUND THEN RETURN false; END IF;

    IF p_offset IS NULL THEN
        IF issued.failures <> 0 THEN RETURN false; END IF;
        IF issued.closed THEN RETURN true; END IF;
        added := issued.item_count - bit_count(issued.acked);
        issued.acked := repeat('1', issued.item_count)::varbit;
    ELSE
        IF p_offset < p_start OR p_offset >= p_start + issued.item_count THEN RETURN false; END IF;
        relative_offset := p_offset - p_start;
        IF get_bit(issued.acked, relative_offset) = 1 THEN RETURN p_error IS NULL; END IF;
        IF issued.failures > 0 AND EXISTS (
            SELECT FROM aq.block_error AS e WHERE e.block_id = p_id AND e.item_offset = p_offset
        ) THEN
            RETURN EXISTS (SELECT FROM aq.block_error AS e WHERE e.block_id = p_id
                           AND e.item_offset = p_offset AND e.error_text = p_error);
        END IF;
        IF p_error IS NOT NULL THEN
            INSERT INTO aq.block_error VALUES (p_id, p_start, p_offset, p_error, clock_timestamp());
            issued.failures := issued.failures + 1;
            added := 0;
        ELSE
            issued.acked := set_bit(issued.acked, relative_offset, 1);
            added := 1;
        END IF;
    END IF;

    UPDATE aq.block_issue SET acked = issued.acked, failures = issued.failures,
        closed = (bit_count(issued.acked) + issued.failures = issued.item_count)
    WHERE block_id = p_id AND first_offset = p_start;
    IF added > 0 THEN
        UPDATE aq.once_block SET ack_count = ack_count + added WHERE block_id = p_id
        RETURNING NOT hourly AND (scheduled_at IS NULL OR trimmed) AND ack_count = next_offset AND (trimmed OR next_offset = item_count) INTO STRICT complete;
        IF complete THEN DELETE FROM aq.block_body WHERE block_id = p_id; END IF;
    END IF;
    RETURN true;
END
$$;

CREATE OR REPLACE FUNCTION aq.ack_block(p_id uuid, p_start integer, p_receipt uuid)
RETURNS boolean LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT aq._finish_block(p_id, p_start, p_receipt, NULL, NULL)
$$;
CREATE OR REPLACE FUNCTION aq.ack_item(p_id uuid, p_start integer, p_receipt uuid, p_offset integer)
RETURNS boolean LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT CASE WHEN p_offset IS NULL THEN false
                ELSE aq._finish_block(p_id, p_start, p_receipt, p_offset, NULL) END
$$;
CREATE OR REPLACE FUNCTION aq.fail_item(p_id uuid, p_start integer, p_receipt uuid, p_offset integer, p_error text)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF p_offset IS NULL OR p_error IS NULL OR btrim(p_error) = '' THEN
        RAISE EXCEPTION 'failure needs item offset and error description' USING ERRCODE = '22023';
    END IF;
    RETURN aq._finish_block(p_id, p_start, p_receipt, p_offset, p_error);
END
$$;

-- Expand only unresolved offsets for operator queries. An elapsed timer never
-- changes the dispatch cursor. Failure, expiry and timeout are disjoint.
CREATE OR REPLACE VIEW aq.block_dlq AS
SELECT contents.lane_id, contents.block_id, contents.item_offset, reason, dead_at, error_text,
       CASE WHEN contents.buffered THEN substring(contents.body FROM 17) ELSE contents.body END AS payload,
       CASE WHEN contents.buffered THEN encode(substring(contents.body FROM 1 FOR 16),'hex')::uuid END AS event_id
FROM (
    SELECT b.lane_id, i.block_id, (n.ord-1)::integer AS item_offset, 'ack_timeout'::text AS reason,
           i.ack_due_at AS dead_at, NULL::text AS error_text, n.body AS body, b.buffered
    FROM aq.block_issue AS i
    JOIN aq.once_block AS b USING (block_id)
    JOIN LATERAL (
        SELECT storage.bodies FROM aq.block_body storage WHERE NOT b.hourly AND storage.block_id=b.block_id
        UNION ALL
        SELECT storage.bodies FROM aq.ttl_payload storage
        WHERE b.hourly AND storage.id=b.block_id AND storage.expires_at=b.expires_at AND storage.is_block
        UNION ALL
        SELECT storage.bodies FROM aq.schedule_payload storage
        WHERE b.scheduled_at IS NOT NULL AND NOT b.trimmed
          AND storage.scheduled_at=b.scheduled_at AND storage.block_id=b.block_id
    ) d ON true
    CROSS JOIN LATERAL unnest(d.bodies) WITH ORDINALITY AS n(body,ord)
    WHERE NOT i.closed AND i.ack_due_at <= statement_timestamp()
      AND CASE WHEN n.ord > i.first_offset AND n.ord <= i.first_offset+i.item_count
               THEN get_bit(i.acked,(n.ord-1)::integer-i.first_offset)=0 ELSE false END
      AND NOT EXISTS (SELECT FROM aq.block_error AS e WHERE e.block_id=i.block_id AND e.item_offset=(n.ord-1)::integer)
    UNION ALL
    SELECT b.lane_id, e.block_id, e.item_offset, 'failed', e.failed_at, e.error_text, d.bodies[e.item_offset+1], b.buffered
    FROM aq.block_error AS e JOIN aq.once_block AS b USING (block_id) JOIN LATERAL (
        SELECT storage.bodies FROM aq.block_body storage WHERE NOT b.hourly AND storage.block_id=b.block_id
        UNION ALL
        SELECT storage.bodies FROM aq.ttl_payload storage
        WHERE b.hourly AND storage.id=b.block_id AND storage.expires_at=b.expires_at AND storage.is_block
        UNION ALL
        SELECT storage.bodies FROM aq.schedule_payload storage
        WHERE b.scheduled_at IS NOT NULL AND NOT b.trimmed
          AND storage.scheduled_at=b.scheduled_at AND storage.block_id=b.block_id
    ) d ON true
    UNION ALL
    SELECT b.lane_id,b.block_id,(n.ord-1)::integer,'expired',b.expires_at,NULL,n.body,b.buffered
    FROM aq.once_block b JOIN aq.block_body d USING(block_id)
    CROSS JOIN LATERAL unnest(d.bodies) WITH ORDINALITY n(body,ord)
    WHERE b.scheduled_at IS NULL AND NOT b.hourly AND NOT b.trimmed AND b.next_offset<b.item_count
      AND b.expires_at<=statement_timestamp() AND n.ord>b.next_offset
    UNION ALL
    SELECT b.lane_id,b.block_id,(n.ord-1)::integer,'expired',b.expires_at,NULL,n.body,b.buffered
    FROM aq.once_block b JOIN aq.ttl_payload d ON d.expires_at=b.expires_at AND d.id=b.block_id AND d.is_block
    CROSS JOIN LATERAL unnest(d.bodies) WITH ORDINALITY n(body,ord)
    WHERE b.scheduled_at IS NULL AND b.hourly AND b.next_offset<b.item_count AND n.ord>b.next_offset
      AND b.expires_at<=statement_timestamp()
      AND b.expires_at >= (SELECT min(h.starts_at) FROM aq.ttl_hour h)
    UNION ALL
    SELECT b.lane_id,b.block_id,(n.ord-1)::integer,'expired',b.expires_at,NULL,n.body,b.buffered
    FROM aq.once_block b JOIN aq.schedule_payload d
      ON d.scheduled_at=b.scheduled_at AND d.block_id=b.block_id
    CROSS JOIN LATERAL unnest(d.bodies) WITH ORDINALITY n(body,ord)
    WHERE b.scheduled_at IS NOT NULL AND NOT b.trimmed AND b.next_offset<b.item_count
      AND n.ord>b.next_offset AND b.expires_at<=statement_timestamp()
) AS contents;

REVOKE ALL ON TABLE aq.once_block, aq.block_body, aq.block_issue, aq.block_error, aq.buffered_event, aq.block_dlq FROM PUBLIC;
REVOKE ALL ON FUNCTION aq.enqueue_block(bigint,uuid,bytea[],interval),
    aq.consume_block(bigint,integer,interval), aq._consume_block(bigint,integer,interval,boolean),
    aq.enqueue_buffered(bigint,uuid[],bytea[],interval), aq.consume_buffered(bigint,integer,interval),
    aq._finish_block(uuid,integer,uuid,integer,text),
    aq.ack_block(uuid,integer,uuid), aq.ack_item(uuid,integer,uuid,integer),
    aq.fail_item(uuid,integer,uuid,integer,text) FROM PUBLIC;
-- The immutable array and small dispatch row commit together. A worker reads
-- that same array directly. No timer inserts into a second queue.

-- All-shard and shard-specific scans use the exact same due ordering. A block
-- stays on its original shard even after a partial grant or a server upgrade.
CREATE INDEX IF NOT EXISTS scheduled_due ON aq.once_block
    (lane_id,buffered,scheduled_at,block_id)
    WHERE scheduled_at IS NOT NULL AND NOT schedule_expired AND NOT trimmed AND next_offset<item_count AND NOT hibernated;
CREATE INDEX IF NOT EXISTS scheduled_shard_due ON aq.once_block
    (lane_id,buffered,schedule_shard,scheduled_at,block_id)
    WHERE scheduled_at IS NOT NULL AND NOT schedule_expired AND NOT trimmed AND next_offset<item_count AND NOT hibernated;
CREATE INDEX IF NOT EXISTS scheduled_expiry ON aq.once_block(expires_at)
    WHERE scheduled_at IS NOT NULL AND NOT schedule_expired AND NOT trimmed
      AND next_offset<item_count AND expires_at IS NOT NULL;
-- Two bounded lookups for retention. Even a fully expired hour with millions
-- of records must not require an index walk under the parent's DDL lock.
CREATE INDEX IF NOT EXISTS scheduled_outstanding ON aq.once_block (scheduled_at)
    WHERE scheduled_at IS NOT NULL AND NOT trimmed AND ack_count<next_offset;
CREATE INDEX IF NOT EXISTS scheduled_keep_until ON aq.once_block
    (date_bin(interval '1 hour',scheduled_at,timestamptz 'epoch'),coalesce(expires_at,'infinity'::timestamptz))
    WHERE scheduled_at IS NOT NULL AND NOT trimmed AND next_offset<item_count;

-- Hot hours are prepared ahead of time. A sparse far-future reservation
-- only needs its own hour. Never create thousands of intervening partitions.
CREATE OR REPLACE FUNCTION aq._ensure_schedule_hour(p_at timestamptz)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_at IS NULL OR NOT isfinite(p_at) THEN
        RAISE EXCEPTION 'a finite scheduled time is required' USING ERRCODE='22023';
    END IF;
    -- Take the INSERT relation lock before checking membership. Retirement
    -- cannot drop an old hour between the lookup and a backdated insert.
    LOCK TABLE ONLY aq.schedule_payload IN ROW EXCLUSIVE MODE;
    IF NOT EXISTS (SELECT FROM aq.schedule_hour h WHERE h.starts_at=date_trunc('hour',p_at,'UTC')) THEN
        PERFORM aq.prepare_schedule_hours(p_at,1);
    END IF;
END
$$;

-- Stable block ID and position, or UUID ledger for a buffered group.
CREATE OR REPLACE FUNCTION aq._store_schedule_v8(cold boolean,p_lane bigint,p_id uuid,p_bodies bytea[],
    p_at timestamptz,p_expiry timestamptz,p_buffered boolean)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    fingerprint bytea;
    shard_number smallint := get_byte(sha256(uuid_send(p_id)),0) & 15;
BEGIN
    IF NOT p_buffered THEN
        fingerprint := sha256(array_send(p_bodies));
    END IF;
    INSERT INTO aq.once_block(hibernated,block_id,lane_id,item_count,buffered,payload_hash,
                              expires_at,scheduled_at,schedule_shard)
    VALUES (cold,p_id,p_lane,cardinality(p_bodies),p_buffered,fingerprint,p_expiry,p_at,shard_number)
    ON CONFLICT (block_id) DO NOTHING;
    IF NOT FOUND THEN
        IF p_buffered OR NOT EXISTS (
            SELECT FROM aq.once_block b WHERE b.block_id=p_id AND b.lane_id=p_lane
            AND b.scheduled_at=p_at AND NOT b.buffered AND b.payload_hash=fingerprint
        ) THEN
            RAISE EXCEPTION 'block ID reused for another schedule, lane or payload' USING ERRCODE='22023';
        END IF;
        RETURN false;
    END IF;
    -- Only new registrations may create an hour. Replays after retention
    -- must not recreate old partitions.
    PERFORM aq._ensure_schedule_hour(p_at);
    INSERT INTO aq.schedule_payload(scheduled_at,block_id,bodies) VALUES(p_at,p_id,p_bodies);
    RETURN true;
END
$$;

CREATE OR REPLACE FUNCTION aq.send_at_block(
    p_lane bigint,p_block_id uuid,p_bodies bytea[],p_at timestamptz,p_ttl interval DEFAULT NULL
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' AS $$
DECLARE
    cold boolean := aq._publish_cold(p_lane);
    expiry timestamptz := aq._deadline(p_at,p_ttl);
BEGIN
    IF p_lane IS NULL OR p_block_id IS NULL OR p_bodies IS NULL OR cardinality(p_bodies) NOT BETWEEN 1 AND 1000
       OR array_ndims(p_bodies)<>1 OR array_lower(p_bodies,1)<>1 THEN
        RAISE EXCEPTION 'expected lane, block UUID and 1..1000 bodies' USING ERRCODE='22023';
    END IF;
    IF array_position(p_bodies,NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'null block body' USING ERRCODE='22023';
    END IF;
    IF p_at IS NULL OR NOT isfinite(p_at) THEN
        RAISE EXCEPTION 'a finite scheduled time is required' USING ERRCODE='22023';
    END IF;
    RETURN aq._store_schedule_v8(cold,p_lane,p_block_id,p_bodies,p_at,expiry,false);
END
$$;

CREATE OR REPLACE FUNCTION aq.send_at(
    p_lane bigint,p_id uuid,p_body bytea,p_at timestamptz,p_ttl interval DEFAULT NULL
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' AS $$
DECLARE
    cold boolean := aq._publish_cold(p_lane);
    expiry timestamptz := aq._deadline(p_at,p_ttl);
    batch_id uuid := gen_random_uuid();
    fingerprint bytea := sha256(p_body);
BEGIN
    IF p_lane IS NULL OR p_id IS NULL OR p_body IS NULL THEN
        RAISE EXCEPTION 'expected lane, event UUID and body' USING ERRCODE='22023';
    END IF;
    IF p_at IS NULL OR NOT isfinite(p_at) THEN
        RAISE EXCEPTION 'a finite scheduled time is required' USING ERRCODE='22023';
    END IF;
    INSERT INTO aq.buffered_event(event_id,lane_id,payload_hash,block_id,request_pos,scheduled_at)
    VALUES(p_id,p_lane,fingerprint,batch_id,1,p_at) ON CONFLICT(event_id) DO NOTHING;
    IF NOT FOUND THEN
        IF NOT EXISTS (SELECT FROM aq.buffered_event e WHERE e.event_id=p_id AND e.lane_id=p_lane
                       AND e.scheduled_at=p_at AND e.payload_hash=fingerprint) THEN
            RAISE EXCEPTION 'event UUID reused for another schedule, lane or payload' USING ERRCODE='22023';
        END IF;
        RETURN false;
    END IF;
    RETURN aq._store_schedule_v8(cold,p_lane,batch_id,ARRAY[uuid_send(p_id)||p_body],p_at,expiry,true);
END
$$;

-- One helper validates both overloads before registering IDs in a common
-- order. Matching retries preserve the original TTL and never reissue work.
CREATE OR REPLACE FUNCTION aq._schedule_input(p_lane bigint,p_ids uuid[],p_bodies bytea[])
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_lane IS NULL OR p_ids IS NULL OR p_bodies IS NULL OR cardinality(p_ids) NOT BETWEEN 1 AND 1000
       OR cardinality(p_ids)<>cardinality(p_bodies) OR array_ndims(p_ids)<>1 OR array_ndims(p_bodies)<>1
       OR array_lower(p_ids,1)<>1 OR array_lower(p_bodies,1)<>1 THEN
        RAISE EXCEPTION 'expected 1..1000 paired UUIDs and bodies' USING ERRCODE='22023';
    END IF;
    IF array_position(p_ids,NULL) IS NOT NULL OR array_position(p_bodies,NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'null event ID or body' USING ERRCODE='22023';
    END IF;
END
$$;

CREATE OR REPLACE FUNCTION aq.send_at_batch(
    p_lane bigint,p_ids uuid[],p_bodies bytea[],p_at timestamptz,p_ttl interval DEFAULT NULL
) RETURNS integer[] LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' AS $$
DECLARE
    cold boolean := aq._publish_cold(p_lane);
    expiry timestamptz := aq._deadline(p_at,p_ttl);
    batch_id uuid := gen_random_uuid();
    positions integer[];
    fresh bytea[];
BEGIN
    PERFORM aq._schedule_input(p_lane,p_ids,p_bodies);
    IF p_at IS NULL OR NOT isfinite(p_at) THEN
        RAISE EXCEPTION 'a finite scheduled time is required' USING ERRCODE='22023';
    END IF;
    BEGIN
        INSERT INTO aq.buffered_event(event_id,lane_id,payload_hash,block_id,request_pos,scheduled_at)
        SELECT i.id,p_lane,sha256(i.body),batch_id,i.ord,p_at
        FROM unnest(p_ids,p_bodies) WITH ORDINALITY i(id,body,ord)
        ORDER BY i.id,i.ord;
        positions := ARRAY(SELECT generate_series(1,cardinality(p_ids)));
        fresh := ARRAY(SELECT uuid_send(i.id)||i.body FROM unnest(p_ids,p_bodies) i(id,body));
    EXCEPTION WHEN unique_violation THEN
        WITH added AS (
            INSERT INTO aq.buffered_event(event_id,lane_id,payload_hash,block_id,request_pos,scheduled_at)
            SELECT i.id,p_lane,sha256(i.body),batch_id,i.ord,p_at
            FROM unnest(p_ids,p_bodies) WITH ORDINALITY i(id,body,ord)
            ORDER BY i.id,i.ord ON CONFLICT(event_id) DO NOTHING RETURNING request_pos
        )
        SELECT ARRAY(SELECT request_pos FROM added ORDER BY request_pos) INTO positions;
        IF EXISTS (
            SELECT FROM unnest(p_ids,p_bodies) i(id,body)
            LEFT JOIN LATERAL (SELECT x.* FROM aq.buffered_event x WHERE x.event_id=i.id LIMIT 1) e ON true
            WHERE e.scheduled_at IS DISTINCT FROM p_at OR e.lane_id IS DISTINCT FROM p_lane
               OR e.payload_hash IS DISTINCT FROM sha256(i.body)
        ) THEN
            RAISE EXCEPTION 'event UUID reused for another schedule, lane or payload' USING ERRCODE='22023';
        END IF;
        fresh := ARRAY(SELECT uuid_send(i.id)||i.body FROM unnest(p_ids,p_bodies) WITH ORDINALITY i(id,body,ord)
                       JOIN unnest(positions) a(pos) ON a.pos=i.ord ORDER BY i.ord);
    END;
    IF cardinality(positions)>0 THEN
        PERFORM aq._store_schedule_v8(cold,p_lane,batch_id,fresh,p_at,expiry,true);
    END IF;
    RETURN positions;
END
$$;

-- Different timestamps in one SQL call. Deduplicate globally in UUID order
-- BEFORE grouping. One block per distinct instant, never round to a minute.
CREATE OR REPLACE FUNCTION aq.send_at_batch(
    p_lane bigint,p_ids uuid[],p_bodies bytea[],p_times timestamptz[],p_ttl interval DEFAULT NULL
) RETURNS integer[] LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' AS $$
DECLARE
    cold boolean := aq._publish_cold(p_lane);
    n integer;
    positions integer[];
    batch_ids uuid[];
    bucket timestamptz;
BEGIN
    PERFORM aq._schedule_input(p_lane,p_ids,p_bodies);
    IF p_times IS NULL OR array_ndims(p_times)<>1 OR array_lower(p_times,1)<>1
       OR cardinality(p_times)<>cardinality(p_ids)
       OR EXISTS (SELECT FROM unnest(p_times) v WHERE v IS NULL OR NOT isfinite(v)) THEN
        RAISE EXCEPTION 'one finite timestamp per event required' USING ERRCODE='22023';
    END IF;
    IF p_times[1]=ALL(p_times) THEN
        RETURN aq.send_at_batch(p_lane,p_ids,p_bodies,p_times[1],p_ttl);
    END IF;
    PERFORM aq._deadline(p_times[1],p_ttl);
    WITH groups AS MATERIALIZED (
        SELECT v AS due,gen_random_uuid() AS batch_id FROM (SELECT DISTINCT unnest(p_times) AS v) z
    ), added AS (
        INSERT INTO aq.buffered_event(event_id,lane_id,payload_hash,block_id,request_pos,scheduled_at)
        SELECT i.id,p_lane,sha256(i.body),g.batch_id,i.ord,i.due
        FROM unnest(p_ids,p_bodies,p_times) WITH ORDINALITY i(id,body,due,ord)
        JOIN groups g USING(due) ORDER BY i.id,i.ord ON CONFLICT(event_id) DO NOTHING
        RETURNING request_pos,block_id
    )
    SELECT coalesce(array_agg(request_pos ORDER BY request_pos),'{}'::integer[]),
           array_agg(block_id ORDER BY request_pos)
    INTO positions,batch_ids FROM added;
    n := cardinality(positions);
    IF n<cardinality(p_ids) AND EXISTS (
        SELECT FROM unnest(p_ids,p_bodies,p_times) i(id,body,due)
        LEFT JOIN LATERAL (SELECT x.* FROM aq.buffered_event x WHERE x.event_id=i.id LIMIT 1) e ON true
        WHERE e.scheduled_at IS DISTINCT FROM i.due OR e.lane_id IS DISTINCT FROM p_lane
           OR e.payload_hash IS DISTINCT FROM sha256(i.body)
    ) THEN
        RAISE EXCEPTION 'event UUID reused for another schedule, lane or payload' USING ERRCODE='22023';
    END IF;
    IF n=0 THEN RETURN positions; END IF;
    -- Touch the catalog once per distinct hour, not once per event. Carry
    -- fresh block IDs from RETURNING instead of reading the UUID ledger back.
    FOR bucket IN
        SELECT DISTINCT date_trunc('hour',p_times[v]) FROM unnest(positions) v ORDER BY 1
    LOOP
        PERFORM aq._ensure_schedule_hour(bucket);
    END LOOP;
    WITH batches AS MATERIALIZED (
        SELECT i.due,a.id AS batch_id,array_agg(uuid_send(i.id)||i.body ORDER BY i.ord) AS bodies
        FROM unnest(p_ids,p_bodies,p_times) WITH ORDINALITY i(id,body,due,ord)
        JOIN unnest(positions,batch_ids) a(pos,id) ON a.pos=i.ord
        GROUP BY i.due,a.id
    ), states AS (
        INSERT INTO aq.once_block(hibernated,block_id,lane_id,item_count,buffered,expires_at,scheduled_at,schedule_shard)
        SELECT cold,batch_id,p_lane,cardinality(bodies),true,aq._deadline(due,p_ttl),due,
               get_byte(sha256(uuid_send(batch_id)),0) & 15 FROM batches
    )
    INSERT INTO aq.schedule_payload(scheduled_at,block_id,bodies)
    SELECT due,batch_id,bodies FROM batches;
    RETURN positions;
END
$$;

CREATE OR REPLACE FUNCTION aq.consume_scheduled(
    p_lane bigint,p_limit integer DEFAULT 1000,p_timeout interval DEFAULT interval '15 minutes',
    p_buffered boolean DEFAULT true,p_shard integer DEFAULT NULL
) RETURNS TABLE(block_id uuid,first_offset integer,receipt uuid,item_count integer,data bytea,
                expires_at timestamptz,ack_due_at timestamptz,scheduled_at timestamptz,shard integer)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    b aq.once_block%ROWTYPE;
    t timestamptz := statement_timestamp();
    keys text[];
    wanted integer;
    end_offset integer;
BEGIN
    IF p_lane IS NULL OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000
       OR p_timeout IS NULL OR p_buffered IS NULL OR p_shard NOT BETWEEN 0 AND 15 THEN
        RAISE EXCEPTION 'expected lane, limit 1..1000, timeout, mode and optional shard 0..15' USING ERRCODE='22023';
    END IF;
    PERFORM aq._deadline(t,p_timeout);
    -- The visible tuple must pass BOTH normal MVCC visibility and our
    -- upper bound. A session never advances a global time watermark.
    IF p_shard IS NULL THEN
        SELECT s.* INTO b FROM aq.once_block s
        WHERE NOT s.hibernated AND s.lane_id=p_lane AND s.buffered=p_buffered AND NOT s.schedule_expired AND NOT s.trimmed
          AND s.next_offset<s.item_count AND s.scheduled_at<=t AND (s.expires_at IS NULL OR s.expires_at>t)
        ORDER BY s.scheduled_at,s.block_id LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
    ELSE
        SELECT s.* INTO b FROM aq.once_block s
        WHERE NOT s.hibernated AND s.lane_id=p_lane AND s.buffered=p_buffered AND NOT s.schedule_expired AND NOT s.trimmed AND s.schedule_shard=p_shard
          AND s.next_offset<s.item_count AND s.scheduled_at<=t AND (s.expires_at IS NULL OR s.expires_at>t)
        ORDER BY s.scheduled_at,s.block_id LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
    END IF;
    IF NOT FOUND THEN RETURN; END IF;
    SELECT l.quota_keys INTO STRICT keys FROM aq.lane l WHERE l.lane_id=p_lane FOR KEY SHARE OF l;
    IF cardinality(keys)>0 THEN PERFORM aq.lock_quota_keys(keys); END IF;
    t := clock_timestamp();
    IF b.scheduled_at>t OR b.expires_at<=t THEN RETURN; END IF;
    wanted := least(p_limit,b.item_count-b.next_offset);
    SELECT q.granted INTO STRICT item_count FROM aq._take_locked_quota_at(keys,wanted,t) q;
    IF item_count=0 THEN RETURN; END IF;
    block_id := b.block_id;
    first_offset := b.next_offset;
    receipt := gen_random_uuid();
    expires_at := b.expires_at;
    ack_due_at := aq._deadline(t,p_timeout);
    scheduled_at := b.scheduled_at;
    shard := b.schedule_shard;
    end_offset := b.next_offset+item_count;
    UPDATE aq.once_block s SET next_offset=end_offset
        WHERE s.block_id=b.block_id;
    INSERT INTO aq.block_issue(block_id,first_offset,item_count,receipt,issued_at,ack_due_at,acked)
    VALUES (block_id,first_offset,item_count,receipt,t,ack_due_at,repeat('0',item_count)::varbit);
    SELECT array_send(CASE WHEN item_count=b.item_count THEN d.bodies
                           ELSE d.bodies[first_offset+1:first_offset+item_count] END)
    INTO STRICT data FROM aq.schedule_payload d
    WHERE d.scheduled_at=b.scheduled_at AND d.block_id=b.block_id;
    RETURN NEXT;
END
$$;

-- Combine completion and the next claim. A replay of a completed ticket
-- cannot advance the cursor a second time. Plain ack_block stays idempotent.
CREATE OR REPLACE FUNCTION aq.ack_and_consume_scheduled(
    p_lane bigint,p_previous uuid,p_first integer,p_receipt uuid,
    p_limit integer DEFAULT 1000,p_timeout interval DEFAULT interval '15 minutes',
    p_buffered boolean DEFAULT true,p_shard integer DEFAULT NULL
) RETURNS TABLE(acknowledged boolean,block_id uuid,first_offset integer,receipt uuid,item_count integer,
                data bytea,expires_at timestamptz,ack_due_at timestamptz,scheduled_at timestamptz,shard integer)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    added integer;
    remove_archive boolean;
BEGIN
    acknowledged := false;
    IF num_nonnulls(p_previous,p_first,p_receipt)>0 THEN
        IF num_nonnulls(p_previous,p_first,p_receipt)<>3 THEN
            RAISE EXCEPTION 'expected a complete scheduled ticket or all NULLs' USING ERRCODE='22023';
        END IF;
        SELECT i.item_count-bit_count(i.acked) INTO added
        FROM aq.block_issue i JOIN aq.once_block b ON b.block_id=i.block_id
        WHERE i.block_id=p_previous AND i.first_offset=p_first AND i.receipt=p_receipt
          AND NOT i.closed AND i.failures=0 AND b.scheduled_at IS NOT NULL
          AND b.lane_id=p_lane AND b.buffered=p_buffered
        FOR NO KEY UPDATE OF i;
        IF NOT FOUND THEN RETURN NEXT; RETURN; END IF;
        UPDATE aq.block_issue i SET closed=true,acked=repeat('1',i.item_count)::varbit
        WHERE i.block_id=p_previous AND i.first_offset=p_first;
        UPDATE aq.once_block b SET ack_count=b.ack_count+added WHERE b.block_id=p_previous
        RETURNING b.trimmed AND b.ack_count=b.next_offset INTO STRICT remove_archive;
        IF remove_archive THEN DELETE FROM aq.block_body a WHERE a.block_id=p_previous; END IF;
        acknowledged := true;
    END IF;
    SELECT s.* INTO block_id,first_offset,receipt,item_count,data,expires_at,ack_due_at,scheduled_at,shard
    FROM aq.consume_scheduled(p_lane,p_limit,p_timeout,p_buffered,p_shard) s;
    RETURN NEXT;
END
$$;
REVOKE ALL ON FUNCTION aq.ack_and_consume_scheduled(bigint,uuid,integer,uuid,integer,interval,boolean,integer) FROM PUBLIC;

-- On an empty poll the SDK sleeps outside the transaction and connection
-- pool. A bounded delay also discovers earlier or late-committing arrivals.
CREATE OR REPLACE FUNCTION aq.schedule_wait_ms(
    p_lane bigint,p_buffered boolean DEFAULT true,p_shard integer DEFAULT NULL,p_cap_ms integer DEFAULT 200
) RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    t timestamptz := clock_timestamp();
    due timestamptz;
    reset_at timestamptz;
BEGIN
    IF p_lane IS NULL OR p_buffered IS NULL OR p_shard NOT BETWEEN 0 AND 15
       OR p_cap_ms IS NULL OR p_cap_ms NOT BETWEEN 1 AND 1000 THEN
        RAISE EXCEPTION 'invalid lane, mode, shard or wait cap' USING ERRCODE='22023';
    END IF;
    IF p_shard IS NULL THEN
        SELECT s.scheduled_at INTO due FROM aq.once_block s
        WHERE NOT s.hibernated AND s.lane_id=p_lane AND s.buffered=p_buffered AND NOT s.schedule_expired AND NOT s.trimmed
          AND s.next_offset<s.item_count AND s.scheduled_at IS NOT NULL
          AND (s.expires_at IS NULL OR s.expires_at>t)
        ORDER BY s.scheduled_at,s.block_id LIMIT 1;
    ELSE
        SELECT s.scheduled_at INTO due FROM aq.once_block s
        WHERE NOT s.hibernated AND s.lane_id=p_lane AND s.buffered=p_buffered AND NOT s.schedule_expired AND NOT s.trimmed
          AND s.schedule_shard=p_shard
          AND s.next_offset<s.item_count AND s.scheduled_at IS NOT NULL
          AND (s.expires_at IS NULL OR s.expires_at>t)
        ORDER BY s.scheduled_at,s.block_id LIMIT 1;
    END IF;
    IF NOT FOUND THEN RETURN p_cap_ms; END IF;
    SELECT max(CASE WHEN q.group_state NOT IN ('ACTIVE','DRAINING') THEN 'infinity'::timestamptz
               ELSE greatest(CASE WHEN q.capacity<9223372036854775807 THEN q.group_hold_until END,q.window_start +
                  CASE WHEN q.used>=q.capacity THEN make_interval(secs=>q.window_seconds)
                       ELSE interval '0' END) END)
    INTO reset_at FROM aq.lane l JOIN aq.quota q ON q.quota_key=ANY(l.quota_keys)
    WHERE l.lane_id=p_lane;
    IF reset_at='infinity'::timestamptz THEN RETURN p_cap_ms; END IF;
    RETURN least(p_cap_ms,greatest(0,ceil(extract(epoch FROM (greatest(due,reset_at)-clock_timestamp()))*1000)))::integer;
END
$$;

-- A logical bucket does not round actual due times and needs no mutable
-- counter shared by all publishers. Filter by lane and time for monitoring.
CREATE OR REPLACE VIEW aq.schedule_minutes AS
SELECT lane_id, buffered, schedule_shard AS shard,
       date_bin(interval '1 minute',scheduled_at,timestamptz 'epoch') AS minute_start,
       min(scheduled_at) AS first_due, max(scheduled_at) AS last_due,
       count(*) AS blocks, sum(item_count-next_offset) AS pending
FROM aq.once_block
WHERE scheduled_at IS NOT NULL AND NOT schedule_expired AND NOT trimmed AND next_offset<item_count
  AND (expires_at IS NULL OR expires_at>statement_timestamp())
GROUP BY lane_id,buffered,schedule_shard,date_bin(interval '1 minute',scheduled_at,timestamptz 'epoch');

REVOKE ALL ON TABLE aq.schedule_minutes FROM PUBLIC;
REVOKE ALL ON FUNCTION aq._ensure_schedule_hour(timestamptz),
    aq._store_schedule_v8(boolean,bigint,uuid,bytea[],timestamptz,timestamptz,boolean),
    aq._schedule_input(bigint,uuid[],bytea[]),
    aq.send_at(bigint,uuid,bytea,timestamptz,interval),
    aq.send_at_batch(bigint,uuid[],bytea[],timestamptz,interval),
    aq.send_at_batch(bigint,uuid[],bytea[],timestamptz[],interval),
    aq.send_at_block(bigint,uuid,bytea[],timestamptz,interval),
    aq.consume_scheduled(bigint,integer,interval,boolean,integer),
    aq.schedule_wait_ms(bigint,boolean,integer,integer) FROM PUBLIC;
-- Optional 1-message paths. The same tables, indexes, quotas, receipts and
-- storage policies as the regular APIs. No producer or consumer arrays.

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
-- Shared fixed-window quotas with a bounded, transactional balance per shard.
-- The administrative API is owner-only. Claims run in short READ COMMITTED
-- transactions, after locking one candidate. No issuing work outside SQL.

CREATE TABLE IF NOT EXISTS aq.scale_credit (
    lane_id bigint NOT NULL REFERENCES aq.lane ON DELETE CASCADE,
    shard smallint NOT NULL CHECK (shard BETWEEN 0 AND 15),
    quantum integer NOT NULL CHECK (quantum BETWEEN 1 AND 65536),
    quota_keys text[] NOT NULL,
    remaining integer NOT NULL DEFAULT 0 CHECK (remaining>=0 AND remaining<quantum),
    valid_from timestamptz,
    valid_until timestamptz,
    retry_at timestamptz,
    PRIMARY KEY(lane_id,shard),
    CHECK (remaining=0 OR (valid_from IS NOT NULL AND valid_until IS NOT NULL AND valid_from<valid_until))
) WITH (fillfactor=65);

-- Serialize with lane policy changes. Discard obsolete credits, never refund
-- an old charge into a potentially different window. Reapplying is a no-op.
CREATE OR REPLACE FUNCTION aq.configure_scale(p_lane bigint,p_quantum integer)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE keys text[];
BEGIN
    IF p_lane IS NULL OR p_quantum IS NULL OR p_quantum NOT BETWEEN 1 AND 65536 THEN
        RAISE EXCEPTION 'lane and quantum 1..65536 required' USING ERRCODE='22023';
    END IF;
    -- Serialize first provisioning with group policy changes. A newly
    -- created cache cannot be missed by an in-progress pause or rate edit.
    PERFORM pg_advisory_xact_lock(1634828657,7);
    SELECT l.quota_keys INTO STRICT keys FROM aq.lane l WHERE l.lane_id=p_lane FOR NO KEY UPDATE;
    INSERT INTO aq.scale_credit AS c(lane_id,shard,quantum,quota_keys)
    SELECT p_lane,g,p_quantum,keys FROM generate_series(0,15) g
    ON CONFLICT(lane_id,shard) DO UPDATE SET
        quantum=excluded.quantum,quota_keys=excluded.quota_keys,remaining=0,
        valid_from=NULL,valid_until=NULL,retry_at=NULL
    WHERE c.quantum<>excluded.quantum OR c.quota_keys IS DISTINCT FROM excluded.quota_keys;
END
$$;

CREATE OR REPLACE FUNCTION aq._reset_scale() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    UPDATE aq.scale_credit SET quota_keys=NEW.quota_keys,remaining=0,
        valid_from=NULL,valid_until=NULL,retry_at=NULL WHERE lane_id=NEW.lane_id;
    RETURN NULL;
END
$$;
CREATE OR REPLACE TRIGGER reset_scale_after_policy_change AFTER UPDATE OF quota_keys ON aq.lane
FOR EACH ROW WHEN (OLD.quota_keys IS DISTINCT FROM NEW.quota_keys)
EXECUTE FUNCTION aq._reset_scale();

-- Optional group-wide prepaid balance for high fan-out, single-key lanes.
-- It costs 16 rows per enabled group regardless of group cardinality.
CREATE TABLE IF NOT EXISTS aq.group_credit (
    group_key text COLLATE "C" REFERENCES aq.quota(quota_key) ON DELETE CASCADE,
    shard smallint NOT NULL CHECK (shard BETWEEN 0 AND 15),
    quantum integer NOT NULL CHECK (quantum BETWEEN 1 AND 65536),
    remaining integer NOT NULL DEFAULT 0 CHECK (remaining>=0 AND remaining<quantum),
    valid_from timestamptz, valid_until timestamptz,
    PRIMARY KEY(group_key,shard),
    CHECK (remaining=0 OR (valid_from IS NOT NULL AND valid_until>valid_from AND valid_until IS NOT NULL))
) WITH (fillfactor=60);
REVOKE ALL ON aq.group_credit FROM PUBLIC;

-- The global ledger is also used by legacy workers. Only the refill needs
-- locks on global rows. Charge in the intersection of all aligned windows.
-- A single claim spends at most p_wanted credits and reports its clock sample.
CREATE OR REPLACE FUNCTION aq._scale_take(
    p_lane bigint,p_shard integer,p_wanted integer,p_due timestamptz,p_expiry timestamptz
) RETURNS TABLE(granted integer,admitted_at timestamptz)
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    c record;
    donor record;
    policy record;
    credit record;
    single_key text;
    shared boolean;
    reserved integer;
    carry integer:=0;
    window_at timestamptz;
    spent bigint;
    keys text[];
    configured boolean;
    requested integer := p_wanted;
    charged integer;
    next_check timestamptz;
    lo timestamptz;
    hi timestamptz;
BEGIN
    IF p_lane IS NULL OR p_shard IS NULL OR p_shard NOT BETWEEN 0 AND 15
        OR p_wanted IS NULL OR p_wanted<1 THEN
        RAISE EXCEPTION 'lane, shard 0..15 and positive request required' USING ERRCODE='22023';
    END IF;
    granted := 0;
    SELECT s.ctid AS pos,s.remaining,s.valid_from,s.valid_until,s.retry_at,s.quantum,s.quota_keys
    INTO c FROM ONLY aq.scale_credit s WHERE s.lane_id=p_lane AND s.shard=p_shard FOR NO KEY UPDATE;
    configured := FOUND;
    IF configured THEN
        admitted_at := clock_timestamp();
        IF p_due>admitted_at OR p_expiry<=admitted_at THEN RETURN NEXT; RETURN; END IF;
        IF cardinality(c.quota_keys)=0 THEN granted:=p_wanted; RETURN NEXT; RETURN; END IF;
        IF c.remaining>0 AND c.valid_from<=admitted_at AND admitted_at<c.valid_until THEN
            granted := least(p_wanted,c.remaining);
            UPDATE ONLY aq.scale_credit s SET remaining=c.remaining-granted WHERE s.ctid=c.pos;
            IF NOT FOUND THEN RAISE serialization_failure; END IF;
            RETURN NEXT; RETURN;
        END IF;
        keys := c.quota_keys;
    ELSE
        SELECT l.quota_keys INTO STRICT keys FROM aq.lane l WHERE l.lane_id=p_lane FOR KEY SHARE OF l;
    END IF;

    -- Large fan-out groups usually have a single direct counter and no
    -- preallocation. Lock, read and debit its current tuple without sorting
    -- a one-key array or making a second ledger lookup. Preserve the same
    -- post-lock TTL, pause, clock rollback and window-change checks.
    IF NOT configured AND cardinality(keys)=1 AND array_ndims(keys)=1 THEN
        single_key:=keys[array_lower(keys,1)];
        SELECT g.ctid AS pos,g.remaining,g.quantum,g.valid_from,g.valid_until
          INTO credit FROM ONLY aq.group_credit g WHERE g.group_key=single_key
          AND g.shard=p_shard FOR NO KEY UPDATE;
        shared:=FOUND;
        IF shared AND credit.remaining>0 THEN
            admitted_at:=clock_timestamp();
            IF p_due>admitted_at OR p_expiry<=admitted_at THEN RETURN NEXT; RETURN; END IF;
            IF credit.remaining>=p_wanted AND credit.valid_from<=admitted_at AND admitted_at<credit.valid_until THEN
                granted:=least(credit.remaining,p_wanted);
                UPDATE ONLY aq.group_credit SET remaining=credit.remaining-granted WHERE ctid=credit.pos;
                IF NOT FOUND THEN RAISE serialization_failure; END IF;
                RETURN NEXT; RETURN;
            END IF;
        END IF;
        SELECT q.ctid AS pos,q.group_state,q.group_hold_until,q.window_seconds,
               q.window_start,q.capacity,q.used INTO policy
        FROM ONLY aq.quota q WHERE q.quota_key=single_key FOR NO KEY UPDATE;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'unknown quota key in %',keys USING ERRCODE='22023';
        END IF;
        admitted_at:=clock_timestamp();
        IF p_due>admitted_at OR p_expiry<=admitted_at OR
           policy.group_state NOT IN ('ACTIVE','DRAINING') OR
           (policy.group_state IS NOT NULL AND policy.group_hold_until>admitted_at
            AND policy.capacity<9223372036854775807) THEN
            RETURN NEXT; RETURN;
        END IF;
        window_at:=date_bin(make_interval(secs=>policy.window_seconds),admitted_at,'epoch'::timestamptz);
        IF policy.window_start>window_at THEN RETURN NEXT; RETURN; END IF;
        spent:=CASE WHEN policy.window_start=window_at THEN policy.used ELSE 0 END;
        -- A previous single may have left a partial block. Top it up under
        -- the ledger lock if possible. Never carry permits over a boundary.
        IF shared AND credit.valid_from=window_at AND admitted_at<credit.valid_until THEN
            carry:=credit.remaining;
        END IF;
        granted:=carry+greatest(0,least(p_wanted-carry,policy.capacity-spent))::integer;
        IF granted>0 THEN
            reserved:=granted-carry;
            -- No speculation near exhaustion. Whole requests avoid fragmenting blocks.
            IF shared AND policy.capacity-spent>=credit.quantum*16 AND credit.quantum>p_wanted THEN
                reserved:=(credit.quantum/p_wanted)*p_wanted-carry;
            END IF;
            UPDATE ONLY aq.quota SET window_start=window_at,used=spent+reserved WHERE ctid=policy.pos;
            IF NOT FOUND THEN RAISE serialization_failure; END IF;
            IF reserved>granted OR carry>0 THEN
                UPDATE ONLY aq.group_credit SET remaining=reserved+carry-granted,valid_from=window_at,
                    valid_until=window_at+make_interval(secs=>policy.window_seconds) WHERE ctid=credit.pos;
                IF NOT FOUND THEN RAISE serialization_failure; END IF;
            END IF;
        ELSIF shared THEN
            -- A different slot may still hold unspent permits for this same group.
            -- Never wait for another slot after locking the global ledger.
            SELECT g.ctid AS pos,g.remaining,g.valid_from,g.valid_until INTO donor
            FROM ONLY aq.group_credit g WHERE g.group_key=single_key AND g.remaining>0
              AND g.valid_from=window_at AND admitted_at<g.valid_until
            LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
            IF FOUND THEN
                admitted_at:=clock_timestamp();
                IF p_due>admitted_at OR p_expiry<=admitted_at OR admitted_at<donor.valid_from
                   OR admitted_at>=donor.valid_until THEN RETURN NEXT; RETURN; END IF;
                granted:=least(p_wanted,donor.remaining);
                UPDATE ONLY aq.group_credit SET remaining=donor.remaining-granted WHERE ctid=donor.pos;
                IF NOT FOUND THEN RAISE serialization_failure; END IF;
            END IF;
        END IF;
        RETURN NEXT; RETURN;
    END IF;

    IF NOT configured OR c.retry_at IS NULL OR admitted_at>=c.retry_at THEN
        IF cardinality(keys)>0 THEN PERFORM aq.lock_quota_keys(keys); END IF;
        admitted_at := clock_timestamp();
        IF p_due>admitted_at OR p_expiry<=admitted_at THEN RETURN NEXT; RETURN; END IF;
        IF cardinality(keys)=0 THEN granted:=p_wanted; RETURN NEXT; RETURN; END IF;
        -- Reduce speculative reservations as the tightest quota runs out.
        -- A requested block can still consume all remaining permits directly.
        IF configured AND c.quantum>p_wanted THEN
            SELECT greatest(p_wanted,least(c.quantum,min(
                CASE WHEN q.window_start+make_interval(secs=>q.window_seconds)>admitted_at
                     THEN q.capacity-q.used ELSE q.capacity END
            )/16))::integer INTO requested
            FROM aq.quota q WHERE q.quota_key=ANY(keys);
            requested := (requested/p_wanted)*p_wanted;
        END IF;
        SELECT q.granted,q.retry_at INTO STRICT charged,next_check
        FROM aq._take_locked_quota_at(keys,requested,admitted_at) q;
        granted := least(charged,p_wanted);
        IF NOT configured THEN RETURN NEXT; RETURN; END IF;
        IF charged>granted THEN
            SELECT max(q.window_start),min(q.window_start+make_interval(secs=>q.window_seconds))
            INTO lo,hi FROM aq.quota q WHERE q.quota_key=ANY(keys);
        END IF;
        IF charged>granted OR next_check IS NOT NULL OR c.remaining>0 OR c.retry_at IS NOT NULL THEN
            UPDATE ONLY aq.scale_credit s SET remaining=charged-granted,valid_from=lo,valid_until=hi,
                retry_at=next_check WHERE s.ctid=c.pos;
            IF NOT FOUND THEN RAISE serialization_failure; END IF;
        END IF;
        IF granted>0 THEN RETURN NEXT; RETURN; END IF;
    ELSIF c.remaining>0 AND c.valid_until<=admitted_at THEN
        UPDATE ONLY aq.scale_credit s SET remaining=0,valid_from=NULL,valid_until=NULL WHERE s.ctid=c.pos;
    END IF;

    -- A pause cleared every local balance for this lane. There is
    -- nothing to borrow until resume invalidates the negative cache.
    IF next_check='infinity' OR c.retry_at='infinity' THEN RETURN NEXT; RETURN; END IF;
    -- Shared capacity is exhausted. Spend a balance already paid by this
    -- same lane without blocking the owner or acquiring a second quota lock.
    -- SKIP LOCKED also avoids inversion with a concurrent refill or reset.
    SELECT s.ctid AS pos,s.remaining,s.valid_from,s.valid_until INTO donor
    FROM ONLY aq.scale_credit s
    WHERE s.lane_id=p_lane AND s.shard<>p_shard AND s.quota_keys=keys
      AND s.remaining>0 AND s.valid_from<=admitted_at AND admitted_at<s.valid_until
    LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
    IF FOUND THEN
        admitted_at := clock_timestamp();
        IF p_due>admitted_at OR p_expiry<=admitted_at OR admitted_at<donor.valid_from
           OR admitted_at>=donor.valid_until THEN RETURN NEXT; RETURN; END IF;
        granted := least(p_wanted,donor.remaining);
        UPDATE ONLY aq.scale_credit s SET remaining=donor.remaining-granted WHERE s.ctid=donor.pos;
        IF NOT FOUND THEN RAISE serialization_failure; END IF;
    END IF;
    RETURN NEXT;
END
$$;

REVOKE ALL ON TABLE aq.scale_credit FROM PUBLIC;
REVOKE ALL ON FUNCTION aq.configure_scale(bigint,integer),aq._reset_scale(),
    aq._scale_take(bigint,integer,integer,timestamptz,timestamptz) FROM PUBLIC;
-- Queue state stays in the original tables. Each index covers only pending
-- rows. The original global UUID constraints and old workers remain valid.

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
-- All administrative calls run as the owner, in separate READ COMMITTED
-- transactions. Copy only issued and unresolved items, never the ACK history.

CREATE OR REPLACE FUNCTION aq.retire_ttl_hour(p_keep_hours integer, p_limit integer DEFAULT 500)
RETURNS TABLE(starts_at timestamptz, preserved integer, dropped boolean, bytes_released bigint)
LANGUAGE plpgsql SET search_path = pg_catalog,pg_temp SET TimeZone = 'UTC' SET lock_timeout='15ms' AS $$
DECLARE
    h aq.ttl_hour%ROWTYPE;
    hi timestamptz;
    n integer;
    tab text;
BEGIN
    IF p_keep_hours IS NULL OR p_keep_hours NOT BETWEEN 0 AND 87600 OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'expected 0..87600 retention hours, 1..10000 rows' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'run maintenance in READ COMMITTED';
    END IF;
    IF NOT pg_try_advisory_xact_lock(170525,101) THEN RETURN; END IF;
    SELECT t.* INTO h FROM aq.ttl_hour AS t
    WHERE t.starts_at + make_interval(hours => 1+p_keep_hours) <= clock_timestamp()
    ORDER BY t.starts_at LIMIT 1 FOR UPDATE;
    IF NOT FOUND THEN RETURN; END IF;
    starts_at := h.starts_at;
    hi := starts_at + interval '1 hour';
    dropped := false;
    bytes_released := 0;
    -- In-flight and failed messages retain their original receipts. Under
    -- concurrent ACK the locked row either disappears from this predicate
    -- or ACK runs after the archive operation and clears the inline body.
    WITH todo AS MATERIALIZED (
        SELECT j.event_id,j.expires_at FROM aq.once_job j WHERE j.hourly
        AND j.receipt IS NOT NULL AND j.acked_at IS NULL
        AND j.expires_at>=h.starts_at AND j.expires_at<hi
        LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    )
    UPDATE aq.once_job j SET hourly=false,payload=d.payload
    FROM todo t JOIN aq.ttl_payload d ON d.expires_at>=h.starts_at AND d.expires_at<hi AND d.expires_at=t.expires_at AND d.id=t.event_id AND NOT d.is_block
    WHERE j.event_id=t.event_id;
    GET DIAGNOSTICS preserved = ROW_COUNT;
    IF preserved < p_limit THEN
        WITH todo AS MATERIALIZED (
            SELECT b.block_id,b.expires_at,b.next_offset FROM aq.once_block b WHERE b.hourly
            AND b.ack_count<b.next_offset AND b.expires_at>=h.starts_at AND b.expires_at<hi
            LIMIT (p_limit-preserved) FOR NO KEY UPDATE SKIP LOCKED
        ), kept AS (
            INSERT INTO aq.block_body(block_id,bodies)
            SELECT t.block_id,d.bodies[1:t.next_offset]
            FROM todo t JOIN aq.ttl_payload d ON d.expires_at>=h.starts_at AND d.expires_at<hi AND d.expires_at=t.expires_at AND d.id=t.block_id AND d.is_block
            RETURNING block_id
        )
        UPDATE aq.once_block b SET hourly=false,trimmed=true FROM kept k WHERE b.block_id=k.block_id;
        GET DIAGNOSTICS n = ROW_COUNT;
        preserved := preserved + n;
    END IF;
    -- Commit the copies before attempting DDL. Queue for at most 15ms on
    -- the parent, so continuous short queries cannot starve maintenance.
    IF preserved > 0 THEN RETURN NEXT; RETURN; END IF;
    tab := 'payload_h' || (extract(epoch FROM h.starts_at)::bigint / 3600)::text;
    IF to_regclass(format('aq.%I',tab)) IS DISTINCT FROM h.part OR NOT EXISTS (
        SELECT FROM pg_inherits WHERE inhparent='aq.ttl_payload'::regclass AND inhrelid=h.part
    ) THEN RAISE EXCEPTION 'unrecognized TTL partition'; END IF;
    BEGIN
        LOCK TABLE ONLY aq.ttl_payload IN ACCESS EXCLUSIVE MODE;
        EXECUTE format('LOCK TABLE aq.%I IN ACCESS EXCLUSIVE MODE NOWAIT',tab);
        IF EXISTS (SELECT FROM aq.once_job j WHERE j.hourly AND j.receipt IS NOT NULL AND j.acked_at IS NULL
                   AND j.expires_at>=h.starts_at AND j.expires_at<hi)
           OR EXISTS (SELECT FROM aq.once_block b WHERE b.hourly AND b.ack_count<b.next_offset
                      AND b.expires_at>=h.starts_at AND b.expires_at<hi) THEN
            RAISE lock_not_available;
        END IF;
        bytes_released := pg_total_relation_size(h.part);
        EXECUTE format('DROP TABLE aq.%I',tab);
        DELETE FROM aq.ttl_hour t WHERE t.starts_at=h.starts_at;
        dropped := true;
    EXCEPTION WHEN lock_not_available THEN
        bytes_released := 0;
    END;
    RETURN NEXT;
END
$$;
-- Old installations and out-of-coverage TTLs have inline bodies. Touch
-- only those rows, never all the historical ownership or hourly records.
CREATE OR REPLACE FUNCTION aq.prune_inline_ttl(p_keep_hours integer,p_limit integer DEFAULT 500)
RETURNS integer LANGUAGE plpgsql SET search_path = pg_catalog,pg_temp AS $$
DECLARE
    cutoff timestamptz;
    singles integer;
    blocks integer;
BEGIN
    IF p_keep_hours IS NULL OR p_keep_hours NOT BETWEEN 0 AND 87600 OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'expected 0..87600 retention hours, 1..10000 rows' USING ERRCODE='22023';
    END IF;
    cutoff := date_trunc('hour',clock_timestamp(),'UTC') - make_interval(hours=>p_keep_hours);
    WITH old AS MATERIALIZED (
        SELECT event_id FROM aq.once_job WHERE NOT hourly AND NOT trimmed
        AND receipt IS NULL AND expires_at<cutoff ORDER BY expires_at
        LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    )
    UPDATE aq.once_job a SET trimmed=true,payload=NULL FROM old WHERE a.event_id=old.event_id;
    GET DIAGNOSTICS singles = ROW_COUNT;
    WITH old AS MATERIALIZED (
        SELECT block_id,next_offset,ack_count FROM aq.once_block WHERE scheduled_at IS NULL AND NOT hourly AND NOT trimmed
        AND next_offset<item_count AND expires_at<cutoff ORDER BY expires_at
        LIMIT (p_limit-singles) FOR NO KEY UPDATE SKIP LOCKED
    ), removed AS (
        DELETE FROM aq.block_body d USING old WHERE d.block_id=old.block_id
        AND old.next_offset=old.ack_count
    ), kept AS (
        UPDATE aq.block_body d SET bodies=d.bodies[1:old.next_offset]
        FROM old WHERE d.block_id=old.block_id AND old.next_offset>old.ack_count
    )
    UPDATE aq.once_block b SET trimmed=true FROM old WHERE b.block_id=old.block_id;
    GET DIAGNOSTICS blocks = ROW_COUNT;
    RETURN singles+blocks;
END
$$;
REVOKE ALL ON FUNCTION aq.retire_ttl_hour(integer,integer),aq.prune_inline_ttl(integer,integer) FROM PUBLIC;
-- Payload cleanup never makes work eligible. Run in short, autocommitted
-- READ COMMITTED calls on the writer. Lifetime of ownership is independent.

-- Only expired, undelivered state rows need this change. It removes an old
-- prefix from the two due indexes without deleting any payload or receipt.
CREATE OR REPLACE FUNCTION aq.expire_schedule_index(p_limit integer DEFAULT 5000)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    touched integer;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 50000 THEN
        RAISE EXCEPTION 'expected 1..50000 rows' USING ERRCODE='22023';
    END IF;
    WITH stale AS MATERIALIZED (
        SELECT b.block_id FROM aq.once_block b WHERE b.scheduled_at IS NOT NULL
          AND NOT b.schedule_expired AND NOT b.trimmed AND b.next_offset<b.item_count
          AND b.expires_at<=statement_timestamp()
        ORDER BY b.expires_at LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    )
    UPDATE aq.once_block b SET schedule_expired=true FROM stale s WHERE s.block_id=b.block_id;
    GET DIAGNOSTICS touched=ROW_COUNT;
    RETURN touched;
END
$$;

-- Skip a bucket with live undelivered jobs, even if only one slot remains.
-- A TTL-free backlog holds its own hour open, never subsequent hours.
CREATE OR REPLACE FUNCTION aq.retire_schedule_hour(p_keep_hours integer,p_limit integer DEFAULT 500)
RETURNS TABLE(starts_at timestamptz,preserved integer,dropped boolean,bytes_released bigint)
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' SET lock_timeout='15ms' AS $$
DECLARE
    h aq.schedule_hour%ROWTYPE;
    hi timestamptz;
    cutoff timestamptz;
    tab text;
BEGIN
    IF p_keep_hours IS NULL OR p_keep_hours NOT BETWEEN 0 AND 87600 OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'expected 0..87600 retention hours, 1..10000 rows' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'run maintenance in READ COMMITTED';
    END IF;
    IF NOT pg_try_advisory_xact_lock(170525,102) THEN RETURN; END IF;
    cutoff := date_trunc('hour',clock_timestamp())-make_interval(hours=>p_keep_hours);
    SELECT t.* INTO h FROM aq.schedule_hour t WHERE t.starts_at<cutoff
    AND NOT EXISTS (
        SELECT FROM aq.once_block b WHERE b.scheduled_at IS NOT NULL
        AND date_bin(interval '1 hour',b.scheduled_at,timestamptz 'epoch')=t.starts_at
        AND NOT b.trimmed AND b.next_offset<b.item_count
        AND coalesce(b.expires_at,'infinity'::timestamptz)>=cutoff
    ) ORDER BY t.starts_at LIMIT 1 FOR UPDATE OF t SKIP LOCKED;
    IF NOT FOUND THEN RETURN; END IF;
    starts_at := h.starts_at;
    hi := starts_at+interval '1 hour';
    dropped := false;
    bytes_released := 0;

    -- A concurrent registration can target this same past hour. Check the
    -- suffix on the locked row as well as in the final exclusive section.
    BEGIN
        WITH todo AS MATERIALIZED (
            SELECT b.block_id,b.scheduled_at,b.next_offset FROM aq.once_block b
            WHERE b.scheduled_at>=h.starts_at AND b.scheduled_at<hi
              AND NOT b.trimmed AND b.ack_count<b.item_count AND b.ack_count<b.next_offset
              AND (b.next_offset=b.item_count OR b.expires_at<cutoff)
            LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
        ), kept AS (
            INSERT INTO aq.block_body(block_id,bodies)
            SELECT t.block_id,d.bodies[1:t.next_offset]
            FROM todo t JOIN aq.schedule_payload d
            ON d.scheduled_at>=h.starts_at AND d.scheduled_at<hi
            AND d.scheduled_at=t.scheduled_at AND d.block_id=t.block_id
            RETURNING block_id
        )
        UPDATE aq.once_block b SET trimmed=true FROM kept k WHERE b.block_id=k.block_id;
        GET DIAGNOSTICS preserved=ROW_COUNT;
    EXCEPTION WHEN lock_not_available THEN
        preserved := 0;
        RETURN NEXT; RETURN;
    END;
    IF preserved>0 THEN RETURN NEXT; RETURN; END IF;

    tab := 'scheduled_h' || (extract(epoch FROM h.starts_at)::bigint / 3600)::text;
    IF to_regclass(format('aq.%I',tab)) IS DISTINCT FROM h.part OR NOT EXISTS (
        SELECT FROM pg_inherits WHERE inhparent='aq.schedule_payload'::regclass AND inhrelid=h.part
    ) THEN RAISE EXCEPTION 'unrecognized schedule partition'; END IF;
    BEGIN
        LOCK TABLE ONLY aq.schedule_payload IN ACCESS EXCLUSIVE MODE;
        EXECUTE format('LOCK TABLE aq.%I IN ACCESS EXCLUSIVE MODE NOWAIT',tab);
        IF EXISTS (
            SELECT FROM aq.once_block b WHERE b.scheduled_at>=h.starts_at AND b.scheduled_at<hi
            AND NOT b.trimmed AND b.ack_count<b.next_offset
        ) OR EXISTS (
            SELECT FROM aq.once_block b WHERE b.scheduled_at IS NOT NULL
            AND date_bin(interval '1 hour',b.scheduled_at,timestamptz 'epoch')=h.starts_at
            AND NOT b.trimmed AND b.next_offset<b.item_count
            AND coalesce(b.expires_at,'infinity'::timestamptz)>=cutoff
        ) THEN
            RAISE lock_not_available;
        END IF;
        bytes_released := pg_total_relation_size(h.part);
        EXECUTE format('DROP TABLE aq.%I',tab);
        DELETE FROM aq.schedule_hour t WHERE t.starts_at=h.starts_at;
        dropped := true;
    EXCEPTION WHEN lock_not_available THEN
        bytes_released := 0;
    END;
    RETURN NEXT;
END
$$;
REVOKE ALL ON FUNCTION aq.expire_schedule_index(integer),aq.retire_schedule_hour(integer,integer) FROM PUBLIC;
\else
-- Install before queue.sql as the same schema owner. Fixed windows are
-- aligned to multiples of window_seconds since Unix epoch, on the DB clock.
-- A permit authorizes one attempt at claim time; redelivery needs a new permit.
-- A client can spend an entire window's capacity on each side of a boundary.

CREATE SCHEMA IF NOT EXISTS aq;

CREATE TABLE IF NOT EXISTS aq.quota (
    quota_key text COLLATE "C" PRIMARY KEY
        CHECK (btrim(quota_key) <> '' AND octet_length(quota_key) <= 256),
    window_seconds integer NOT NULL CHECK (window_seconds > 0),
    capacity bigint NOT NULL CHECK (capacity > 0),
    window_start timestamptz,
    used bigint NOT NULL DEFAULT 0
) WITH (fillfactor = 70);

-- NULL group_state keeps ordinary quota keys outside group administration.
ALTER TABLE aq.quota ADD COLUMN IF NOT EXISTS group_state text
    CHECK (group_state IN ('ACTIVE','PAUSED','DRAINING','STOPPED','CANCELLED')),
    ADD COLUMN IF NOT EXISTS group_hold_until timestamptz;
-- Keep the exact prior charge on a decrease below actual use, including
-- when the operator increases the budget again in the same window.
DO $limits$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid='aq.quota'::regclass
                   AND conname='quota_used_policy') THEN
        ALTER TABLE aq.quota DROP CONSTRAINT IF EXISTS quota_check,
            ADD CONSTRAINT quota_used_policy CHECK (used>=0 AND (group_state IS NOT NULL OR used<=capacity));
    END IF;
END
$limits$;

-- Repeatable setup. Changing a live policy requires a coordinated administrative
-- cutover. Silently resetting its counter would reopen the current window.
CREATE OR REPLACE FUNCTION aq.set_quota(
    i_key text, i_window_seconds integer, i_capacity bigint
) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF i_key IS NULL OR btrim(i_key) = '' OR octet_length(i_key) > 256
       OR i_window_seconds IS NULL OR i_window_seconds < 1
       OR i_capacity IS NULL OR i_capacity < 1 THEN
        RAISE EXCEPTION 'invalid quota key, window length, or capacity'
            USING ERRCODE = '22023';
    END IF;
    INSERT INTO aq.quota (quota_key, window_seconds, capacity)
    VALUES (i_key, i_window_seconds, i_capacity)
    ON CONFLICT (quota_key) DO NOTHING;
    IF NOT EXISTS (
        SELECT 1 FROM aq.quota AS q WHERE q.quota_key = i_key
          AND q.window_seconds = i_window_seconds AND q.capacity = i_capacity
    ) THEN
        RAISE EXCEPTION 'quota % already exists with a different policy', i_key
            USING ERRCODE = '22023';
    END IF;
END
$$;

-- Acquire all relevant writer-row locks in the same bytewise order for every
-- lane. Validates a lane's immutable set. Intended for a single claim call in
-- a short READ COMMITTED transaction. Locks last until transaction end.
CREATE OR REPLACE FUNCTION aq.lock_quota_keys(i_keys text[])
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE
    v_count integer := coalesce(cardinality(i_keys), 0);
    v_distinct integer;
    v_locked integer;
BEGIN
    IF v_count = 0 THEN RETURN; END IF;
    IF array_ndims(i_keys) <> 1 THEN
        RAISE EXCEPTION 'invalid quota key list' USING ERRCODE = '22023';
    END IF;
    PERFORM q.quota_key FROM aq.quota AS q WHERE q.quota_key = ANY(i_keys)
    ORDER BY q.quota_key FOR NO KEY UPDATE;
    GET DIAGNOSTICS v_locked = ROW_COUNT;
    -- The constrained unique primary key yields one row per distinct valid
    -- key. Expand and classify the input array only when the count differs.
    IF v_locked <> v_count THEN
        IF EXISTS (SELECT 1 FROM unnest(i_keys) AS k(value)
                   WHERE k.value IS NULL OR btrim(k.value) = '' OR octet_length(k.value) > 256) THEN
            RAISE EXCEPTION 'invalid quota key list' USING ERRCODE = '22023';
        END IF;
        SELECT count(DISTINCT k.value COLLATE "C") INTO v_distinct FROM unnest(i_keys) AS k(value);
        IF v_distinct <> v_count THEN
            RAISE EXCEPTION 'quota keys must be unique' USING ERRCODE = '22023';
        END IF;
        RAISE EXCEPTION 'unknown quota key in %', i_keys USING ERRCODE = '22023';
    END IF;
END
$$;

-- Returns the largest admissible prefix of wanted; every admitted message
-- spends one unit from every listed dimension. If some messages are denied,
-- retry_at is the earliest useful recheck assuming no competing admissions.
-- Concurrent lanes sharing a key intentionally serialize on its writer row.
-- Private implementation. Its caller already owns every row lock in i_keys.
-- Pass the post-lock clock sample used to check TTL and timestamp dispatch.
-- An admission on a second boundary must be charged to its own window.
CREATE OR REPLACE FUNCTION aq._take_locked_quota_at(
    i_keys text[], i_wanted integer, p_now timestamptz
)
RETURNS TABLE(granted integer, retry_at timestamptz)
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE
    v_epoch CONSTANT timestamptz := '1970-01-01 00:00:00+00';
    v_quota aq.quota%ROWTYPE;
    v_seconds integer;
    v_uniform boolean := true;
    v_width interval;
    v_start timestamptz;
    v_next timestamptz;
    v_available bigint;
BEGIN
    IF i_wanted IS NULL OR i_wanted < 1 THEN
        RAISE EXCEPTION 'requested permit count must be positive'
            USING ERRCODE = '22023';
    END IF;
    IF p_now IS NULL OR NOT isfinite(p_now) THEN
        RAISE EXCEPTION 'finite admission timestamp required' USING ERRCODE = '22023';
    END IF;
    granted := i_wanted;
    retry_at := NULL;
    IF coalesce(cardinality(i_keys), 0) = 0 THEN
        RETURN NEXT;
        RETURN;
    END IF;
    FOR v_quota IN SELECT * FROM aq.quota AS q WHERE q.quota_key = ANY(i_keys)
    LOOP
        -- Inspect the same locked tuple already needed for rate accounting.
        IF v_quota.group_state IS NOT NULL THEN
            IF v_quota.group_state NOT IN ('ACTIVE','DRAINING') THEN
                granted:=0; retry_at:='infinity'; RETURN NEXT; RETURN;
            ELSIF v_quota.group_hold_until>p_now AND v_quota.capacity<9223372036854775807 THEN
                granted:=0; retry_at:=v_quota.group_hold_until; RETURN NEXT; RETURN;
            END IF;
        END IF;
        -- Provider, tenant and channel usually have the same window. Compute
        -- the boundary once and reuse it when updating all three rows.
        IF v_seconds IS DISTINCT FROM v_quota.window_seconds THEN
            IF v_seconds IS NOT NULL THEN v_uniform := false; END IF;
            v_seconds := v_quota.window_seconds;
            v_width := make_interval(secs => v_seconds);
            v_start := date_bin(v_width, p_now, v_epoch);
        END IF;
        v_next := v_start + v_width;
        IF v_quota.window_start > v_start THEN
            -- If the wall clock moves backwards, never reopen a past window.
            v_available := 0;
            v_next := v_quota.window_start;
            IF v_quota.used >= v_quota.capacity THEN
                v_next := v_next + v_width;
            END IF;
        ELSIF v_quota.window_start = v_start THEN
            v_available := greatest(0,v_quota.capacity - v_quota.used);
        ELSE
            v_available := v_quota.capacity;
        END IF;
        IF v_available < granted THEN
            granted := v_available::integer;
            retry_at := v_next;
        ELSIF v_available = granted THEN
            retry_at := greatest(retry_at, v_next);
        END IF;
    END LOOP;
    IF granted = i_wanted THEN retry_at := NULL; END IF;
    IF granted > 0 AND v_uniform THEN
        UPDATE aq.quota AS q
        SET window_start = v_start,
            used = granted + CASE WHEN q.window_start = v_start THEN q.used ELSE 0::bigint END
        WHERE q.quota_key = ANY(i_keys);
    ELSIF granted > 0 THEN
        UPDATE aq.quota AS q
        SET window_start = date_bin(make_interval(secs => q.window_seconds), p_now, v_epoch),
            used = granted + CASE
                WHEN q.window_start = date_bin(make_interval(secs => q.window_seconds), p_now, v_epoch)
                THEN q.used ELSE 0::bigint END
        WHERE q.quota_key = ANY(i_keys);
    END IF;
    RETURN NEXT;
END
$$;

-- Compatibility for existing callers which don't record a dispatch timestamp.
CREATE OR REPLACE FUNCTION aq._take_locked_quota(i_keys text[], i_wanted integer)
RETURNS TABLE(granted integer, retry_at timestamptz)
LANGUAGE sql SET search_path = pg_catalog AS $$
    SELECT * FROM aq._take_locked_quota_at(i_keys, i_wanted, clock_timestamp())
$$;

CREATE OR REPLACE FUNCTION aq.take_quota(i_keys text[], i_wanted integer)
RETURNS TABLE(granted integer, retry_at timestamptz)
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    PERFORM aq.lock_quota_keys(i_keys);
    RETURN QUERY SELECT q.granted, q.retry_at
                 FROM aq._take_locked_quota_at(i_keys, i_wanted, clock_timestamp()) AS q;
END
$$;

REVOKE ALL ON TABLE aq.quota FROM PUBLIC;
REVOKE ALL ON FUNCTION aq.set_quota(text, integer, bigint),
                       aq.lock_quota_keys(text[]), aq.take_quota(text[], integer),
                       aq._take_locked_quota(text[],integer),
                       aq._take_locked_quota_at(text[],integer,timestamptz)
FROM PUBLIC;

-- Shared fixed-window quotas with a bounded, transactional balance per shard.
-- The administrative API is owner-only. Claims run in short READ COMMITTED
-- transactions, after locking one candidate. No issuing work outside SQL.

CREATE TABLE IF NOT EXISTS aq.scale_credit (
    lane_id bigint NOT NULL REFERENCES aq.lane ON DELETE CASCADE,
    shard smallint NOT NULL CHECK (shard BETWEEN 0 AND 15),
    quantum integer NOT NULL CHECK (quantum BETWEEN 1 AND 65536),
    quota_keys text[] NOT NULL,
    remaining integer NOT NULL DEFAULT 0 CHECK (remaining>=0 AND remaining<quantum),
    valid_from timestamptz,
    valid_until timestamptz,
    retry_at timestamptz,
    PRIMARY KEY(lane_id,shard),
    CHECK (remaining=0 OR (valid_from IS NOT NULL AND valid_until IS NOT NULL AND valid_from<valid_until))
) WITH (fillfactor=65);

-- Serialize with lane policy changes. Discard obsolete credits, never refund
-- an old charge into a potentially different window. Reapplying is a no-op.
CREATE OR REPLACE FUNCTION aq.configure_scale(p_lane bigint,p_quantum integer)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE keys text[];
BEGIN
    IF p_lane IS NULL OR p_quantum IS NULL OR p_quantum NOT BETWEEN 1 AND 65536 THEN
        RAISE EXCEPTION 'lane and quantum 1..65536 required' USING ERRCODE='22023';
    END IF;
    -- Serialize first provisioning with group policy changes. A newly
    -- created cache cannot be missed by an in-progress pause or rate edit.
    PERFORM pg_advisory_xact_lock(1634828657,7);
    SELECT l.quota_keys INTO STRICT keys FROM aq.lane l WHERE l.lane_id=p_lane FOR NO KEY UPDATE;
    INSERT INTO aq.scale_credit AS c(lane_id,shard,quantum,quota_keys)
    SELECT p_lane,g,p_quantum,keys FROM generate_series(0,15) g
    ON CONFLICT(lane_id,shard) DO UPDATE SET
        quantum=excluded.quantum,quota_keys=excluded.quota_keys,remaining=0,
        valid_from=NULL,valid_until=NULL,retry_at=NULL
    WHERE c.quantum<>excluded.quantum OR c.quota_keys IS DISTINCT FROM excluded.quota_keys;
END
$$;

CREATE OR REPLACE FUNCTION aq._reset_scale() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    UPDATE aq.scale_credit SET quota_keys=NEW.quota_keys,remaining=0,
        valid_from=NULL,valid_until=NULL,retry_at=NULL WHERE lane_id=NEW.lane_id;
    RETURN NULL;
END
$$;
CREATE OR REPLACE TRIGGER reset_scale_after_policy_change AFTER UPDATE OF quota_keys ON aq.lane
FOR EACH ROW WHEN (OLD.quota_keys IS DISTINCT FROM NEW.quota_keys)
EXECUTE FUNCTION aq._reset_scale();

-- Optional group-wide prepaid balance for high fan-out, single-key lanes.
-- It costs 16 rows per enabled group regardless of group cardinality.
CREATE TABLE IF NOT EXISTS aq.group_credit (
    group_key text COLLATE "C" REFERENCES aq.quota(quota_key) ON DELETE CASCADE,
    shard smallint NOT NULL CHECK (shard BETWEEN 0 AND 15),
    quantum integer NOT NULL CHECK (quantum BETWEEN 1 AND 65536),
    remaining integer NOT NULL DEFAULT 0 CHECK (remaining>=0 AND remaining<quantum),
    valid_from timestamptz, valid_until timestamptz,
    PRIMARY KEY(group_key,shard),
    CHECK (remaining=0 OR (valid_from IS NOT NULL AND valid_until>valid_from AND valid_until IS NOT NULL))
) WITH (fillfactor=60);
REVOKE ALL ON aq.group_credit FROM PUBLIC;

-- The global ledger is also used by legacy workers. Only the refill needs
-- locks on global rows. Charge in the intersection of all aligned windows.
-- A single claim spends at most p_wanted credits and reports its clock sample.
CREATE OR REPLACE FUNCTION aq._scale_take(
    p_lane bigint,p_shard integer,p_wanted integer,p_due timestamptz,p_expiry timestamptz
) RETURNS TABLE(granted integer,admitted_at timestamptz)
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    c record;
    donor record;
    policy record;
    credit record;
    single_key text;
    shared boolean;
    reserved integer;
    carry integer:=0;
    window_at timestamptz;
    spent bigint;
    keys text[];
    configured boolean;
    requested integer := p_wanted;
    charged integer;
    next_check timestamptz;
    lo timestamptz;
    hi timestamptz;
BEGIN
    IF p_lane IS NULL OR p_shard IS NULL OR p_shard NOT BETWEEN 0 AND 15
        OR p_wanted IS NULL OR p_wanted<1 THEN
        RAISE EXCEPTION 'lane, shard 0..15 and positive request required' USING ERRCODE='22023';
    END IF;
    granted := 0;
    SELECT s.ctid AS pos,s.remaining,s.valid_from,s.valid_until,s.retry_at,s.quantum,s.quota_keys
    INTO c FROM ONLY aq.scale_credit s WHERE s.lane_id=p_lane AND s.shard=p_shard FOR NO KEY UPDATE;
    configured := FOUND;
    IF configured THEN
        admitted_at := clock_timestamp();
        IF p_due>admitted_at OR p_expiry<=admitted_at THEN RETURN NEXT; RETURN; END IF;
        IF cardinality(c.quota_keys)=0 THEN granted:=p_wanted; RETURN NEXT; RETURN; END IF;
        IF c.remaining>0 AND c.valid_from<=admitted_at AND admitted_at<c.valid_until THEN
            granted := least(p_wanted,c.remaining);
            UPDATE ONLY aq.scale_credit s SET remaining=c.remaining-granted WHERE s.ctid=c.pos;
            IF NOT FOUND THEN RAISE serialization_failure; END IF;
            RETURN NEXT; RETURN;
        END IF;
        keys := c.quota_keys;
    ELSE
        SELECT l.quota_keys INTO STRICT keys FROM aq.lane l WHERE l.lane_id=p_lane FOR KEY SHARE OF l;
    END IF;

    -- Large fan-out groups usually have a single direct counter and no
    -- preallocation. Lock, read and debit its current tuple without sorting
    -- a one-key array or making a second ledger lookup. Preserve the same
    -- post-lock TTL, pause, clock rollback and window-change checks.
    IF NOT configured AND cardinality(keys)=1 AND array_ndims(keys)=1 THEN
        single_key:=keys[array_lower(keys,1)];
        SELECT g.ctid AS pos,g.remaining,g.quantum,g.valid_from,g.valid_until
          INTO credit FROM ONLY aq.group_credit g WHERE g.group_key=single_key
          AND g.shard=p_shard FOR NO KEY UPDATE;
        shared:=FOUND;
        IF shared AND credit.remaining>0 THEN
            admitted_at:=clock_timestamp();
            IF p_due>admitted_at OR p_expiry<=admitted_at THEN RETURN NEXT; RETURN; END IF;
            IF credit.remaining>=p_wanted AND credit.valid_from<=admitted_at AND admitted_at<credit.valid_until THEN
                granted:=least(credit.remaining,p_wanted);
                UPDATE ONLY aq.group_credit SET remaining=credit.remaining-granted WHERE ctid=credit.pos;
                IF NOT FOUND THEN RAISE serialization_failure; END IF;
                RETURN NEXT; RETURN;
            END IF;
        END IF;
        SELECT q.ctid AS pos,q.group_state,q.group_hold_until,q.window_seconds,
               q.window_start,q.capacity,q.used INTO policy
        FROM ONLY aq.quota q WHERE q.quota_key=single_key FOR NO KEY UPDATE;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'unknown quota key in %',keys USING ERRCODE='22023';
        END IF;
        admitted_at:=clock_timestamp();
        IF p_due>admitted_at OR p_expiry<=admitted_at OR
           policy.group_state NOT IN ('ACTIVE','DRAINING') OR
           (policy.group_state IS NOT NULL AND policy.group_hold_until>admitted_at
            AND policy.capacity<9223372036854775807) THEN
            RETURN NEXT; RETURN;
        END IF;
        window_at:=date_bin(make_interval(secs=>policy.window_seconds),admitted_at,'epoch'::timestamptz);
        IF policy.window_start>window_at THEN RETURN NEXT; RETURN; END IF;
        spent:=CASE WHEN policy.window_start=window_at THEN policy.used ELSE 0 END;
        -- A previous single may have left a partial block. Top it up under
        -- the ledger lock if possible. Never carry permits over a boundary.
        IF shared AND credit.valid_from=window_at AND admitted_at<credit.valid_until THEN
            carry:=credit.remaining;
        END IF;
        granted:=carry+greatest(0,least(p_wanted-carry,policy.capacity-spent))::integer;
        IF granted>0 THEN
            reserved:=granted-carry;
            -- No speculation near exhaustion. Whole requests avoid fragmenting blocks.
            IF shared AND policy.capacity-spent>=credit.quantum*16 AND credit.quantum>p_wanted THEN
                reserved:=(credit.quantum/p_wanted)*p_wanted-carry;
            END IF;
            UPDATE ONLY aq.quota SET window_start=window_at,used=spent+reserved WHERE ctid=policy.pos;
            IF NOT FOUND THEN RAISE serialization_failure; END IF;
            IF reserved>granted OR carry>0 THEN
                UPDATE ONLY aq.group_credit SET remaining=reserved+carry-granted,valid_from=window_at,
                    valid_until=window_at+make_interval(secs=>policy.window_seconds) WHERE ctid=credit.pos;
                IF NOT FOUND THEN RAISE serialization_failure; END IF;
            END IF;
        ELSIF shared THEN
            -- A different slot may still hold unspent permits for this same group.
            -- Never wait for another slot after locking the global ledger.
            SELECT g.ctid AS pos,g.remaining,g.valid_from,g.valid_until INTO donor
            FROM ONLY aq.group_credit g WHERE g.group_key=single_key AND g.remaining>0
              AND g.valid_from=window_at AND admitted_at<g.valid_until
            LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
            IF FOUND THEN
                admitted_at:=clock_timestamp();
                IF p_due>admitted_at OR p_expiry<=admitted_at OR admitted_at<donor.valid_from
                   OR admitted_at>=donor.valid_until THEN RETURN NEXT; RETURN; END IF;
                granted:=least(p_wanted,donor.remaining);
                UPDATE ONLY aq.group_credit SET remaining=donor.remaining-granted WHERE ctid=donor.pos;
                IF NOT FOUND THEN RAISE serialization_failure; END IF;
            END IF;
        END IF;
        RETURN NEXT; RETURN;
    END IF;

    IF NOT configured OR c.retry_at IS NULL OR admitted_at>=c.retry_at THEN
        IF cardinality(keys)>0 THEN PERFORM aq.lock_quota_keys(keys); END IF;
        admitted_at := clock_timestamp();
        IF p_due>admitted_at OR p_expiry<=admitted_at THEN RETURN NEXT; RETURN; END IF;
        IF cardinality(keys)=0 THEN granted:=p_wanted; RETURN NEXT; RETURN; END IF;
        -- Reduce speculative reservations as the tightest quota runs out.
        -- A requested block can still consume all remaining permits directly.
        IF configured AND c.quantum>p_wanted THEN
            SELECT greatest(p_wanted,least(c.quantum,min(
                CASE WHEN q.window_start+make_interval(secs=>q.window_seconds)>admitted_at
                     THEN q.capacity-q.used ELSE q.capacity END
            )/16))::integer INTO requested
            FROM aq.quota q WHERE q.quota_key=ANY(keys);
            requested := (requested/p_wanted)*p_wanted;
        END IF;
        SELECT q.granted,q.retry_at INTO STRICT charged,next_check
        FROM aq._take_locked_quota_at(keys,requested,admitted_at) q;
        granted := least(charged,p_wanted);
        IF NOT configured THEN RETURN NEXT; RETURN; END IF;
        IF charged>granted THEN
            SELECT max(q.window_start),min(q.window_start+make_interval(secs=>q.window_seconds))
            INTO lo,hi FROM aq.quota q WHERE q.quota_key=ANY(keys);
        END IF;
        IF charged>granted OR next_check IS NOT NULL OR c.remaining>0 OR c.retry_at IS NOT NULL THEN
            UPDATE ONLY aq.scale_credit s SET remaining=charged-granted,valid_from=lo,valid_until=hi,
                retry_at=next_check WHERE s.ctid=c.pos;
            IF NOT FOUND THEN RAISE serialization_failure; END IF;
        END IF;
        IF granted>0 THEN RETURN NEXT; RETURN; END IF;
    ELSIF c.remaining>0 AND c.valid_until<=admitted_at THEN
        UPDATE ONLY aq.scale_credit s SET remaining=0,valid_from=NULL,valid_until=NULL WHERE s.ctid=c.pos;
    END IF;

    -- A pause cleared every local balance for this lane. There is
    -- nothing to borrow until resume invalidates the negative cache.
    IF next_check='infinity' OR c.retry_at='infinity' THEN RETURN NEXT; RETURN; END IF;
    -- Shared capacity is exhausted. Spend a balance already paid by this
    -- same lane without blocking the owner or acquiring a second quota lock.
    -- SKIP LOCKED also avoids inversion with a concurrent refill or reset.
    SELECT s.ctid AS pos,s.remaining,s.valid_from,s.valid_until INTO donor
    FROM ONLY aq.scale_credit s
    WHERE s.lane_id=p_lane AND s.shard<>p_shard AND s.quota_keys=keys
      AND s.remaining>0 AND s.valid_from<=admitted_at AND admitted_at<s.valid_until
    LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
    IF FOUND THEN
        admitted_at := clock_timestamp();
        IF p_due>admitted_at OR p_expiry<=admitted_at OR admitted_at<donor.valid_from
           OR admitted_at>=donor.valid_until THEN RETURN NEXT; RETURN; END IF;
        granted := least(p_wanted,donor.remaining);
        UPDATE ONLY aq.scale_credit s SET remaining=donor.remaining-granted WHERE s.ctid=donor.pos;
        IF NOT FOUND THEN RAISE serialization_failure; END IF;
    END IF;
    RETURN NEXT;
END
$$;

REVOKE ALL ON TABLE aq.scale_credit FROM PUBLIC;
REVOKE ALL ON FUNCTION aq.configure_scale(bigint,integer),aq._reset_scale(),
    aq._scale_take(bigint,integer,integer,timestamptz,timestamptz) FROM PUBLIC;
\endif
-- Common modules for new and existing installations.
-- Control plane for groups. Requires quota.sql, lane and scale_quota.sql.
-- Operators change policy in short, separate READ COMMITTED transactions.
-- Message processing never takes a group-administration advisory lock.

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

-- A blocked group vetoes the lane. The result lives on the lane, never on
-- individual messages. Direct owner provisioning (including INSERT) works too.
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

-- Each unit prepaid in either cache was charged to every listed key.
-- Refund it only while the entire original intersection is still valid,
-- with both caches and all affected ledgers locked. No stale-window refund.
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

-- S1: one active record per external ID, optionally compacted after body retirement, one immutable binary body.
-- Both kinds of publication use the same ID domain. No block or item bitmap.

CREATE TABLE IF NOT EXISTS aq.s1_job (
    shard integer NOT NULL,
    lane_id bigint NOT NULL REFERENCES aq.lane,
    event_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    scheduled_at timestamptz,
    expires_at timestamptz,
    slot timestamptz NOT NULL,
    issued_at timestamptz,
    ack_due_at timestamptz,
    receipt uuid,
    acked_at timestamptz,
    failed_at timestamptz,
    expired boolean NOT NULL DEFAULT false,
    trimmed boolean NOT NULL DEFAULT false,
    signature bytea NOT NULL,
    error_text text,
    archived bytea,
    PRIMARY KEY(event_id),
    CHECK (shard BETWEEN 0 AND 15),
    CHECK (slot='infinity' OR (expires_at IS NOT NULL AND slot=expires_at)),
    CHECK ((receipt IS NULL)=(issued_at IS NULL) AND (receipt IS NULL)=(ack_due_at IS NULL)),
    CHECK (acked_at IS NULL OR (receipt IS NOT NULL AND failed_at IS NULL)),
    CHECK (failed_at IS NULL OR receipt IS NOT NULL)
) WITH (fillfactor=70);
-- Scheduling, eligibility and timeouts are based on DB time, never producer time.
-- Nothing in the indexes below changes on ACK. Finished rows stay out of the ready index.
ALTER TABLE aq.s1_job ADD COLUMN IF NOT EXISTS hibernated boolean NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS s1_job_sleeping ON aq.s1_job(lane_id) WHERE hibernated;
CREATE INDEX IF NOT EXISTS s1_ready ON aq.s1_job
    (lane_id,shard,coalesce(expires_at,'infinity'::timestamptz),created_at)
    WHERE scheduled_at IS NULL AND receipt IS NULL AND NOT expired AND NOT trimmed AND NOT hibernated;
CREATE INDEX IF NOT EXISTS s1_scheduled ON aq.s1_job(lane_id,shard,scheduled_at)
    WHERE scheduled_at IS NOT NULL AND receipt IS NULL AND NOT expired AND NOT trimmed AND NOT hibernated;
CREATE INDEX IF NOT EXISTS s1_retention ON aq.s1_job USING brin(slot) WITH(pages_per_range=32);
-- Unprepared hours and TTL-free traffic alone need individual pruning.
CREATE INDEX IF NOT EXISTS s1_cold_jobs ON aq.s1_job (event_id)
    WHERE slot='infinity' AND NOT trimmed;
CREATE TABLE IF NOT EXISTS aq.s1_body(
    slot timestamptz NOT NULL,event_id uuid NOT NULL,payload bytea NOT NULL,
    PRIMARY KEY(event_id,slot)
) PARTITION BY RANGE(slot);
ALTER TABLE aq.s1_body ALTER COLUMN payload SET STORAGE EXTERNAL;
CREATE TABLE IF NOT EXISTS aq.s1_cold PARTITION OF aq.s1_body
    FOR VALUES FROM ('infinity') TO (MAXVALUE);
CREATE TABLE IF NOT EXISTS aq.s1_hour(
    starts_at timestamptz PRIMARY KEY,part regclass UNIQUE NOT NULL,
    CHECK (starts_at=date_trunc('hour',starts_at,'UTC'))
);
REVOKE ALL ON TABLE aq.s1_job,aq.s1_body,aq.s1_hour,aq.s1_cold FROM PUBLIC;

-- Administrative functions. Run independently, autocommit, on the writer.
-- One partition per UTC expiry hour for both immediate and scheduled jobs.

CREATE OR REPLACE FUNCTION aq.prepare_s1_hours(
    p_start timestamptz DEFAULT clock_timestamp(), p_hours integer DEFAULT 6
) RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' AS $$
DECLARE
    lo timestamptz;
    hi timestamptz;
    tab text;
    made integer := 0;
BEGIN
    IF p_start IS NULL OR NOT isfinite(p_start) OR p_hours IS NULL OR p_hours NOT BETWEEN 1 AND 168 THEN
        RAISE EXCEPTION 'finite start and 1..168 hours required' USING ERRCODE='22023';
    END IF;
    PERFORM pg_advisory_xact_lock(170525,103);
    lo := date_trunc('hour',p_start);
    FOR n IN 1..p_hours LOOP
        hi := lo + interval '1 hour';
        IF NOT EXISTS (SELECT FROM aq.s1_hour WHERE starts_at=lo) THEN
            tab := 's1_h' || (extract(epoch FROM lo)::bigint / 3600)::text;
            EXECUTE format('CREATE TABLE aq.%I (LIKE aq.s1_body INCLUDING ALL,
                CHECK (slot >= %L AND slot < %L))',tab,lo,hi);
            EXECUTE format('ALTER TABLE aq.s1_body ATTACH PARTITION aq.%I FOR VALUES FROM (%L) TO (%L)',tab,lo,hi);
            EXECUTE format('REVOKE ALL ON TABLE aq.%I FROM PUBLIC',tab);
            INSERT INTO aq.s1_hour(starts_at,part) VALUES (lo,format('aq.%I',tab)::regclass);
            made := made+1;
        END IF;
        lo := hi;
    END LOOP;
    RETURN made;
END
$$;

-- Timeout and explicit failure preserve the receipt but never display it.
-- Unissued expired items remain visible only while a retained body exists.
CREATE OR REPLACE VIEW aq.s1_dlq AS
SELECT j.lane_id,j.event_id,coalesce(j.archived,d.payload) AS payload,
       j.created_at,j.scheduled_at,j.expires_at,j.issued_at,j.ack_due_at,j.error_text,
       CASE WHEN j.receipt IS NULL THEN j.expires_at ELSE coalesce(j.failed_at,j.ack_due_at) END AS dead_at,
       CASE WHEN j.receipt IS NULL THEN 'expired'
            WHEN j.failed_at IS NOT NULL THEN 'failed' ELSE 'ack_timeout' END AS reason
FROM aq.s1_job j LEFT JOIN aq.s1_body d ON d.slot=j.slot AND d.event_id=j.event_id
WHERE j.acked_at IS NULL AND (
       (j.receipt IS NULL AND (j.expired OR j.expires_at<=statement_timestamp()) AND d.event_id IS NOT NULL)
    OR (j.receipt IS NOT NULL AND (j.failed_at IS NOT NULL OR j.ack_due_at<=statement_timestamp()))
);

CREATE OR REPLACE FUNCTION aq.retire_s1_hour(p_keep_hours integer,p_limit integer DEFAULT 500)
RETURNS TABLE(starts_at timestamptz,preserved integer,dropped boolean,bytes_released bigint)
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' SET lock_timeout='15ms' AS $$
DECLARE
    h aq.s1_hour%ROWTYPE;
    hi timestamptz;
    tab text;
    n integer;
BEGIN
    IF p_keep_hours IS NULL OR p_keep_hours NOT BETWEEN 0 AND 87600
       OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'expected 0..87600 retention hours, 1..10000 rows' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'run maintenance in READ COMMITTED';
    END IF;
    IF NOT pg_try_advisory_xact_lock(170525,103) THEN RETURN; END IF;
    SELECT t.* INTO h FROM aq.s1_hour t
    WHERE t.starts_at < date_trunc('hour',clock_timestamp()) - make_interval(hours=>p_keep_hours)
    ORDER BY t.starts_at LIMIT 1 FOR UPDATE;
    IF NOT FOUND THEN RETURN; END IF;
    starts_at := h.starts_at;
    hi := h.starts_at+interval '1 hour';
    dropped := false;
    bytes_released := 0;

    -- Copy only issued, unresolved bodies. A concurrent ACK either wins
    -- before the copy or clears the archived body afterwards.
    WITH todo AS MATERIALIZED (
        SELECT j.shard,j.event_id,j.slot FROM aq.s1_job j
        WHERE j.slot>=h.starts_at AND j.slot<hi AND j.receipt IS NOT NULL
          AND j.acked_at IS NULL AND j.archived IS NULL
        LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    )
    UPDATE aq.s1_job j SET archived=d.payload,trimmed=true
    FROM todo t JOIN aq.s1_body d ON d.slot=t.slot AND d.event_id=t.event_id
        AND d.slot>=h.starts_at AND d.slot<hi
    WHERE j.shard=t.shard AND j.event_id=t.event_id;
    GET DIAGNOSTICS preserved=ROW_COUNT;
    IF preserved>0 THEN RETURN NEXT; RETURN; END IF;

    -- Finalize abandoned ready entries without touching ACKed history.
    -- A worker that already locked such an entry prevents DROP below.
    WITH stale AS MATERIALIZED (
        SELECT j.shard,j.event_id FROM aq.s1_job j
        WHERE j.slot>=h.starts_at AND j.slot<hi AND j.receipt IS NULL AND NOT j.expired
        LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    )
    UPDATE aq.s1_job j SET expired=true FROM stale t
    WHERE j.shard=t.shard AND j.event_id=t.event_id;
    GET DIAGNOSTICS n=ROW_COUNT;
    IF n=p_limit THEN RETURN NEXT; RETURN; END IF;

    tab := 's1_h' || (extract(epoch FROM h.starts_at)::bigint / 3600)::text;
    BEGIN
        LOCK TABLE ONLY aq.s1_body IN ACCESS EXCLUSIVE MODE;
        IF to_regclass(format('aq.%I',tab)) IS DISTINCT FROM h.part OR NOT EXISTS (
            SELECT FROM pg_inherits WHERE inhparent='aq.s1_body'::regclass AND inhrelid=h.part
        ) THEN RAISE EXCEPTION 'unrecognized single-message partition'; END IF;
        EXECUTE format('LOCK TABLE aq.%I IN ACCESS EXCLUSIVE MODE NOWAIT',tab);
        IF hi>date_trunc('hour',clock_timestamp())-make_interval(hours=>p_keep_hours)
           OR EXISTS (
            SELECT FROM aq.s1_job j WHERE j.slot>=h.starts_at AND j.slot<hi AND
            ((j.receipt IS NULL AND NOT j.expired) OR
             (j.receipt IS NOT NULL AND j.acked_at IS NULL AND j.archived IS NULL))
        ) THEN RAISE lock_not_available; END IF;
        bytes_released := pg_total_relation_size(h.part);
        EXECUTE format('DROP TABLE aq.%I',tab);
        DELETE FROM aq.s1_hour t WHERE t.starts_at=h.starts_at;
        dropped := true;
    EXCEPTION WHEN lock_not_available THEN
        bytes_released := 0;
    END;
    RETURN NEXT;
END
$$;

-- Only out-of-coverage and TTL-free jobs use this branch. A TTL-free
-- unresolved body never expires. Confirmed bodies respect the grace period.
CREATE OR REPLACE FUNCTION aq.prune_s1_cold(p_keep_hours integer,p_limit integer DEFAULT 500)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    cutoff timestamptz;
    n integer;
BEGIN
    IF p_keep_hours IS NULL OR p_keep_hours NOT BETWEEN 0 AND 87600
       OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'expected 0..87600 retention hours, 1..10000 rows' USING ERRCODE='22023';
    END IF;
    cutoff := date_trunc('hour',clock_timestamp(),'UTC')-make_interval(hours=>p_keep_hours);
    WITH todo AS MATERIALIZED (
        SELECT j.shard,j.event_id,j.receipt IS NOT NULL AND j.acked_at IS NULL AS keep_body
        FROM aq.s1_job j WHERE j.slot='infinity' AND NOT j.trimmed
          AND coalesce(j.expires_at,j.acked_at)<cutoff
        LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    ), removed AS (
        DELETE FROM aq.s1_body d USING todo t WHERE d.slot='infinity' AND d.event_id=t.event_id
        RETURNING t.shard,t.event_id,t.keep_body,d.payload
    )
    UPDATE aq.s1_job j SET trimmed=true,expired=(j.receipt IS NULL),
           archived=CASE WHEN r.keep_body THEN r.payload END
    FROM removed r WHERE j.shard=r.shard AND j.event_id=r.event_id;
    GET DIAGNOSTICS n=ROW_COUNT;
    RETURN n;
END
$$;

REVOKE ALL ON aq.s1_dlq FROM PUBLIC;
REVOKE ALL ON FUNCTION aq.prepare_s1_hours(timestamptz,integer),
    aq.retire_s1_hour(integer,integer),aq.prune_s1_cold(integer,integer) FROM PUBLIC;
SELECT aq.prepare_s1_hours();

-- No scheduled task is installed. Each maintenance run can compact closed
-- records and retire a whole UTC hour (default protection: 24 complete hours).
-- The active PK serializes all writers. A new writer must also check every
-- applicable history partition AFTER winning the active PK (see s1_put).

SET LOCAL TIME ZONE 'UTC';
-- Older daily partitions remain readable. New copies use only s1_recent.
CREATE TABLE IF NOT EXISTS aq.s1_history (
    event_id uuid NOT NULL,
    receipt uuid,
    scheduled_at timestamptz,
    lane_id bigint NOT NULL,
    closed_day date NOT NULL,
    signature bytea NOT NULL
) PARTITION BY RANGE(closed_day);
CREATE TABLE IF NOT EXISTS aq.s1_day (
    closed_day date PRIMARY KEY,
    part regclass UNIQUE NOT NULL
);
CREATE TABLE IF NOT EXISTS aq.s1_recent (
    event_id uuid NOT NULL,
    receipt uuid,
    scheduled_at timestamptz,
    lane_id bigint NOT NULL,
    closed_hour timestamptz NOT NULL,
    signature bytea NOT NULL
) PARTITION BY RANGE(closed_hour);
CREATE TABLE IF NOT EXISTS aq.s1_history_hour (
    closed_hour timestamptz PRIMARY KEY,
    part regclass UNIQUE NOT NULL,
    CHECK (closed_hour=date_trunc('hour',closed_hour,'UTC'))
);
REVOKE ALL ON TABLE aq.s1_recent,aq.s1_history_hour FROM PUBLIC;
-- A constant-size replay fence for time-ordered IDs. Never move it backwards.
CREATE TABLE IF NOT EXISTS aq.s1_floor (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    first_v7_day date NOT NULL
);
INSERT INTO aq.s1_floor(first_v7_day) VALUES ('-infinity') ON CONFLICT DO NOTHING;
REVOKE ALL ON TABLE aq.s1_history,aq.s1_day,aq.s1_floor FROM PUBLIC;

-- Under READ COMMITTED we can skip the historical indexes for new v7
-- IDs above max_v7 after winning the active PK. Never lower that bound.
-- Legacy compaction stored the later of the ID day and the terminal day.
-- Therefore the last millisecond of the latest old partition is a safe
-- initial upper bound even when upgrading without scanning old UUIDs.
ALTER TABLE aq.s1_floor ADD COLUMN IF NOT EXISTS first_v7_ms bigint NOT NULL DEFAULT 0;
ALTER TABLE aq.s1_floor ADD COLUMN IF NOT EXISTS max_v7 uuid;
WITH legacy AS (SELECT max(closed_day) AS d FROM aq.s1_day)
UPDATE aq.s1_floor SET
    first_v7_ms=greatest(first_v7_ms,CASE WHEN isfinite(first_v7_day)
        THEN (first_v7_day-date '1970-01-01')::bigint * 86400000 END),
    max_v7=greatest(max_v7,CASE WHEN d IS NOT NULL THEN
        (lpad(to_hex(least(281474976710655::bigint,
            greatest(0::bigint,(d-date '1970-01-01'+1)::bigint * 86400000-1))),12,'0')
          ||repeat('f',20))::uuid END)
FROM legacy WHERE singleton;

-- Decode the leading 48 bits directly. -1 means an ID without an RFC v7 timestamp.
CREATE OR REPLACE FUNCTION aq._s1_id_ms(p_id uuid)
RETURNS bigint LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT CASE WHEN pg_catalog.get_byte(pg_catalog.uuid_send(p_id),6) >> 4 = 7
                 AND pg_catalog.get_byte(pg_catalog.uuid_send(p_id),8) >> 6 = 2
        THEN (pg_catalog.get_byte(pg_catalog.uuid_send(p_id),0)::bigint << 40)
           | (pg_catalog.get_byte(pg_catalog.uuid_send(p_id),1)::bigint << 32)
           | (pg_catalog.get_byte(pg_catalog.uuid_send(p_id),2)::bigint << 24)
           | (pg_catalog.get_byte(pg_catalog.uuid_send(p_id),3)::bigint << 16)
           | (pg_catalog.get_byte(pg_catalog.uuid_send(p_id),4)::bigint << 8)
           | pg_catalog.get_byte(pg_catalog.uuid_send(p_id),5)::bigint
        ELSE -1::bigint END
$$;
CREATE OR REPLACE FUNCTION aq._s1_id_day(p_id uuid)
RETURNS date LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT coalesce(date '1970-01-01' + (nullif(aq._s1_id_ms(p_id),-1)/86400000)::integer,
                    '-infinity'::date)
$$;

-- Generate once per logical message and persist before the first attempt.
-- Keep 74 random bits and the RFC variant; use actual UTC Unix milliseconds.
CREATE OR REPLACE FUNCTION aq.s1_new_id()
RETURNS uuid LANGUAGE sql VOLATILE SET search_path=pg_catalog,pg_temp AS $$
    WITH seed AS MATERIALIZED (SELECT uuid_send(gen_random_uuid()) AS r)
    SELECT encode(
        substring(int8send(floor(extract(epoch FROM clock_timestamp())*1000)::bigint) FROM 3 FOR 6)
        || substring(set_byte(r,6,(get_byte(r,6) & 15) | 112) FROM 7), 'hex')::uuid
    FROM seed
$$;
REVOKE ALL ON FUNCTION aq.s1_new_id() FROM PUBLIC;

-- The existing BRIN index covers finite slots. Only trimmed fallback bodies
-- need an additional access path. Normal ACKs never change this predicate.
CREATE INDEX IF NOT EXISTS s1_cold_trimmed ON aq.s1_job(slot)
    WHERE slot='infinity' AND trimmed;

-- A call is an explicit request to forget a full UTC day. For random IDs
-- this permits subsequent republication. Only legacy records use these days.
CREATE OR REPLACE FUNCTION aq.retire_s1_day(p_keep_days integer DEFAULT 1)
RETURNS TABLE(closed_day date,dropped boolean,bytes_released bigint)
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' SET lock_timeout='15ms' AS $$
DECLARE
    h aq.s1_day%ROWTYPE;
    tab text;
BEGIN
    IF p_keep_days IS NULL OR p_keep_days NOT BETWEEN 1 AND 36500 THEN
        RAISE EXCEPTION 'expected 1..36500 full history days' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'run maintenance in READ COMMITTED';
    END IF;
    IF NOT pg_try_advisory_xact_lock(170525,104) THEN RETURN; END IF;
    SELECT t.* INTO h FROM aq.s1_day t
    WHERE t.closed_day < clock_timestamp()::date-p_keep_days
    ORDER BY t.closed_day LIMIT 1 FOR UPDATE;
    IF NOT FOUND THEN RETURN; END IF;
    closed_day:=h.closed_day;
    tab:='s1_d' || (h.closed_day - date '1970-01-01')::text;
    dropped:=false;
    bytes_released:=0;
    BEGIN
        LOCK TABLE ONLY aq.s1_history IN ACCESS EXCLUSIVE MODE;
        IF to_regclass(format('aq.%I',tab)) IS DISTINCT FROM h.part OR NOT EXISTS (
            SELECT FROM pg_inherits WHERE inhparent='aq.s1_history'::regclass AND inhrelid=h.part
        ) THEN RAISE EXCEPTION 'unrecognized history partition'; END IF;
        EXECUTE format('LOCK TABLE aq.%I IN ACCESS EXCLUSIVE MODE NOWAIT',tab);
        IF h.closed_day>=clock_timestamp()::date-p_keep_days THEN RAISE lock_not_available; END IF;
        UPDATE aq.s1_floor SET first_v7_day=greatest(first_v7_day,h.closed_day+1),
            first_v7_ms=greatest(first_v7_ms,(h.closed_day-date '1970-01-01'+1)::bigint * 86400000)
        WHERE singleton;
        IF NOT FOUND THEN RAISE EXCEPTION 'missing replay boundary'; END IF;
        bytes_released:=pg_total_relation_size(h.part);
        EXECUTE format('DROP TABLE aq.%I',tab);
        DELETE FROM aq.s1_day t WHERE t.closed_day=h.closed_day;
        dropped:=true;
    EXCEPTION WHEN lock_not_available THEN
        bytes_released:=0;
    END;
    RETURN NEXT;
END
$$;
-- Drop only when the *end* of the UTC hour is at least p_keep_hours old.
CREATE OR REPLACE FUNCTION aq.retire_s1_history_hour(p_keep_hours integer DEFAULT 24)
RETURNS TABLE(closed_hour timestamptz,dropped boolean,bytes_released bigint)
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' SET lock_timeout='15ms' AS $$
DECLARE
    h aq.s1_history_hour%ROWTYPE;
    hi timestamptz;
    tab text;
BEGIN
    IF p_keep_hours IS NULL OR p_keep_hours NOT BETWEEN 24 AND 876000 THEN
        RAISE EXCEPTION 'expected 24..876000 full history hours' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'run maintenance in READ COMMITTED';
    END IF;
    IF NOT pg_try_advisory_xact_lock(170525,104) THEN RETURN; END IF;
    SELECT t.* INTO h FROM aq.s1_history_hour t
    WHERE t.closed_hour < date_trunc('hour',clock_timestamp())-make_interval(hours=>p_keep_hours)
    ORDER BY t.closed_hour LIMIT 1 FOR UPDATE;
    IF NOT FOUND THEN RETURN; END IF;
    closed_hour:=h.closed_hour;
    hi:=h.closed_hour+interval '1 hour';
    tab:='s1_r' || (extract(epoch FROM h.closed_hour)::bigint/3600)::text;
    dropped:=false;
    bytes_released:=0;
    BEGIN
        LOCK TABLE ONLY aq.s1_recent IN ACCESS EXCLUSIVE MODE;
        IF to_regclass(format('aq.%I',tab)) IS DISTINCT FROM h.part OR NOT EXISTS (
            SELECT FROM pg_inherits WHERE inhparent='aq.s1_recent'::regclass AND inhrelid=h.part
        ) THEN RAISE EXCEPTION 'unrecognized hourly history partition'; END IF;
        EXECUTE format('LOCK TABLE aq.%I IN ACCESS EXCLUSIVE MODE NOWAIT',tab);
        IF hi>clock_timestamp()-make_interval(hours=>p_keep_hours) THEN RAISE lock_not_available; END IF;
        UPDATE aq.s1_floor SET
            first_v7_ms=greatest(first_v7_ms,extract(epoch FROM hi)::bigint*1000),
            first_v7_day=greatest(first_v7_day,hi::date)
        WHERE singleton;
        IF NOT FOUND THEN RAISE EXCEPTION 'missing replay boundary'; END IF;
        bytes_released:=pg_total_relation_size(h.part);
        EXECUTE format('DROP TABLE aq.%I',tab);
        DELETE FROM aq.s1_history_hour t WHERE t.closed_hour=h.closed_hour;
        dropped:=true;
    EXCEPTION WHEN lock_not_available THEN
        bytes_released:=0;
    END;
    RETURN NEXT;
END
$$;
-- Explicit day counts from older scripts still select that duration.
CREATE OR REPLACE PROCEDURE aq.maintain_s1_history(
    p_keep_days integer DEFAULT 1, p_batches integer DEFAULT 20,
    p_keep_hours integer DEFAULT NULL
)
LANGUAGE plpgsql AS $$
BEGIN
    IF p_keep_days IS NULL OR p_keep_days NOT BETWEEN 1 AND 36500 THEN
        RAISE EXCEPTION 'expected 1..36500 full history days' USING ERRCODE='22023';
    END IF;
    CALL aq.maintain_s1_recent(p_keep_days*24,p_batches,p_keep_hours);
END
$$;
REVOKE ALL ON PROCEDURE aq.maintain_s1_history(integer,integer,integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION aq._s1_id_day(uuid),
 aq.retire_s1_day(integer),aq.retire_s1_history_hour(integer),aq._s1_id_ms(uuid) FROM PUBLIC;

-- Shared by fresh installations and the upgrade from 0.8.

-- This step only trims stale prefixes of the ready index. The claim
-- transaction always tests the actual deadline even if maintenance is late.
CREATE OR REPLACE FUNCTION aq.expire_s1_index(p_limit integer DEFAULT 5000)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE n integer;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 50000 THEN
        RAISE EXCEPTION 'expected 1..50000 rows' USING ERRCODE='22023';
    END IF;
    WITH todo AS MATERIALIZED (
        SELECT j.shard,j.event_id FROM aq.s1_job j
        WHERE j.receipt IS NULL AND NOT j.expired AND NOT j.trimmed
          AND j.expires_at<=statement_timestamp()
          -- Spell out the three disjoint branches so the planner can use
          -- s1_job_sleeping, s1_ready and s1_scheduled. The actual deadline
          -- check above still applies to every branch, including paused jobs.
          AND (j.hibernated
            OR (NOT j.hibernated AND j.scheduled_at IS NULL
                AND coalesce(j.expires_at,'infinity'::timestamptz)<=statement_timestamp())
            OR (NOT j.hibernated AND j.scheduled_at IS NOT NULL AND j.scheduled_at<='infinity'))
        ORDER BY j.expires_at LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    )
    UPDATE aq.s1_job j SET expired=true FROM todo t
    WHERE j.shard=t.shard AND j.event_id=t.event_id;
    GET DIAGNOSTICS n=ROW_COUNT;
    RETURN n;
END
$$;

-- Admission to history requires the original body to have been retired.
-- No deadline, receipt, failure, or outstanding reservation can be lost.
-- Selection, row removal, creation of missing hours and insertion all commit
-- together. The small array is bounded, and holds no message bodies.
-- Restrict the planner preference to this function. Favor BRIN plus the
-- trimmed fallback index over re-reading the hot heap from the start. The
-- locked TID is valid only in this statement, never as a cross-commit key.
-- A scan hint may be passed between chunks. All eligibility tests and
-- row locks are acquired anew and a final pass starts without the hint.
CREATE OR REPLACE FUNCTION aq._compact_s1_chunk(
    p_limit integer, p_after tid, OUT moved integer, OUT next_pos tid
)
RETURNS record LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC'
SET plan_cache_mode=force_custom_plan SET enable_seqscan=off SET enable_bitmapscan=on AS $$
DECLARE
    batch aq.s1_recent[];
    hours timestamptz[];
    lo timestamptz;
    hi timestamptz;
    newest uuid;
    tab text;
    cutoff timestamptz;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 50000 THEN
        RAISE EXCEPTION 'expected 1..50000 rows' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'run maintenance in READ COMMITTED';
    END IF;
    moved:=0;
    IF NOT pg_try_advisory_xact_lock(170525,104) THEN RETURN; END IF;
    -- With a cursor, prefer a physical TID range over building the BRIN
    -- bitmap of all previously consumed pages again for each small chunk.
    IF p_after IS NOT NULL THEN
        PERFORM set_config('enable_bitmapscan','off',true);
    END IF;
    -- A concrete cutoff allows a range plan. Keep the inline lookup below
    -- as well in case an older hour was prepared between statements.
    SELECT least(min(h.starts_at),date_trunc('hour',statement_timestamp())) INTO cutoff FROM aq.s1_hour h;
    -- All earlier finite slots have been dropped. Backdated hour preparation
    -- can delay this step but cannot cause early compaction.
    WITH todo AS MATERIALIZED (
        SELECT j.ctid AS pos
        FROM aq.s1_job j
        WHERE (p_after IS NULL OR j.ctid>p_after)
          AND (j.acked_at IS NOT NULL OR (j.receipt IS NULL AND j.expired AND j.expires_at<=statement_timestamp()))
          AND (j.slot<cutoff OR (j.slot='infinity' AND j.trimmed))
          AND ((j.slot='infinity' AND j.trimmed) OR j.slot<(
              SELECT least(min(h.starts_at),date_trunc('hour',statement_timestamp())) FROM aq.s1_hour h
          ))
        LIMIT p_limit FOR UPDATE OF j SKIP LOCKED
    ), closed AS (
        DELETE FROM aq.s1_job j USING todo t WHERE j.ctid=t.pos
        RETURNING j.event_id,j.receipt,j.scheduled_at,j.lane_id,
            greatest(j.created_at,coalesce(j.acked_at,j.expires_at)) AS finished,
            j.signature,aq._s1_id_ms(j.event_id) AS id_ms
    ), entries AS (
        SELECT c.*,date_trunc('hour',greatest(c.finished,
               to_timestamp(nullif(c.id_ms,-1)/1000))) AS bucket FROM closed c
    )
    SELECT array_agg(ROW(e.event_id,e.receipt,e.scheduled_at,e.lane_id,e.bucket,e.signature)::aq.s1_recent),
           array_agg(DISTINCT e.bucket),
           (max(e.event_id::text COLLATE "C") FILTER (WHERE e.id_ms>=0))::uuid,
           (SELECT t.pos FROM todo t ORDER BY t.pos DESC LIMIT 1)
      INTO batch,hours,newest,next_pos FROM entries e;
    IF batch IS NULL THEN RETURN; END IF;
    FOREACH lo IN ARRAY hours LOOP
        IF NOT EXISTS (SELECT FROM aq.s1_history_hour WHERE closed_hour=lo) THEN
            hi:=lo+interval '1 hour';
            tab:='s1_r' || (extract(epoch FROM lo)::bigint/3600)::text;
            EXECUTE format('CREATE TABLE aq.%I (LIKE aq.s1_recent INCLUDING ALL,
                PRIMARY KEY(event_id), CHECK (closed_hour >= %L AND closed_hour < %L))',tab,lo,hi);
            EXECUTE format('ALTER TABLE aq.s1_recent ATTACH PARTITION aq.%I
                FOR VALUES FROM (%L) TO (%L)',tab,lo,hi);
            EXECUTE format('REVOKE ALL ON TABLE aq.%I FROM PUBLIC',tab);
            INSERT INTO aq.s1_history_hour VALUES (lo,format('aq.%I',tab)::regclass);
        END IF;
    END LOOP;
    INSERT INTO aq.s1_recent SELECT * FROM unnest(batch);
    GET DIAGNOSTICS moved=ROW_COUNT;
    IF moved<>cardinality(batch) THEN RAISE EXCEPTION 'incomplete history move'; END IF;
    -- The deletion, new history and upper bound become visible together.
    IF newest IS NOT NULL THEN
        UPDATE aq.s1_floor SET max_v7=greatest(max_v7,newest) WHERE singleton;
        IF NOT FOUND THEN RAISE EXCEPTION 'missing replay boundary'; END IF;
    END IF;
    RETURN;
END
$$;
REVOKE ALL ON FUNCTION aq._compact_s1_chunk(integer,tid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION aq.compact_s1_history(p_limit integer DEFAULT 5000)
RETURNS integer LANGUAGE sql SET search_path=pg_catalog,pg_temp AS $$
    SELECT c.moved FROM aq._compact_s1_chunk(p_limit,NULL) c
$$;

-- A queue with many unclaimed expirations or failed receipts can be held at
-- the body-retirement step before it becomes eligible for compaction. Drain
-- a full chunk again while time remains. Never spin on a failed DROP.
CREATE OR REPLACE PROCEDURE aq.maintain_s1_bodies(p_keep integer,p_keep_all boolean)
LANGUAGE plpgsql AS $$
DECLARE
    stop_at timestamptz:=clock_timestamp()+interval '8 seconds';
    n integer;
    saved integer;
BEGIN
    IF p_keep IS NULL OR p_keep NOT BETWEEN 0 AND 87600 OR p_keep_all IS NULL
       OR current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'expected 0..87600 hours, boolean and READ COMMITTED' USING ERRCODE='22023';
    END IF;
    LOOP
        n:=aq.expire_s1_index(5000);
        COMMIT;
        EXIT WHEN n<5000 OR clock_timestamp()>=stop_at;
        PERFORM pg_sleep(0.002);
    END LOOP;
    LOOP
        SELECT r.preserved INTO saved FROM aq.retire_s1_hour(p_keep,2000) r;
        COMMIT;
        EXIT WHEN coalesce(saved,0)=0 OR clock_timestamp()>=stop_at;
        PERFORM pg_sleep(0.002);
    END LOOP;
    IF p_keep_all THEN
        LOOP
            n:=aq.prune_s1_cold(p_keep,5000);
            COMMIT;
            EXIT WHEN n<5000 OR clock_timestamp()>=stop_at;
            PERFORM pg_sleep(0.002);
        END LOOP;
    END IF;
END
$$;
REVOKE ALL ON PROCEDURE aq.maintain_s1_bodies(integer,boolean) FROM PUBLIC;

-- One observation per automatic run. The foreground never reads or writes
-- this table. Only an unfinished run can seed the next chunk size.
CREATE TABLE IF NOT EXISTS aq.s1_compaction (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    finished_at timestamptz NOT NULL,
    elapsed_ms integer NOT NULL, batches integer NOT NULL,
    moved bigint NOT NULL, pruned bigint NOT NULL,
    peak_chunk integer NOT NULL, next_chunk integer NOT NULL CHECK (next_chunk BETWEEN 1000 AND 10000),
    budget_hit boolean NOT NULL
);
REVOKE ALL ON aq.s1_compaction FROM PUBLIC;

-- Standalone CALL. Each chunk commits before another is selected. A positive
-- p_batches preserves the old 5000-row fixed limit for explicit operator caps.
CREATE OR REPLACE PROCEDURE aq.maintain_s1_recent(
    p_history_hours integer DEFAULT 24, p_batches integer DEFAULT 0,
    p_keep_hours integer DEFAULT NULL
)
LANGUAGE plpgsql AS $$
DECLARE
    started timestamptz:=clock_timestamp();
    tick timestamptz;
    cost_ms integer;
    chunk integer:=5000;
    peak integer:=0;
    transferred integer;
    after_pos tid;
    next_pos tid;
    trimmed integer:=0;
    moved_total bigint:=0;
    pruned_total bigint:=0;
    rounds integer:=0;
    hit boolean:=false;
    more_cold boolean:=p_keep_hours IS NOT NULL;
BEGIN
    IF p_history_hours IS NULL OR p_history_hours NOT BETWEEN 24 AND 876000
       OR p_batches IS NULL OR p_batches NOT BETWEEN 0 AND 10000
       OR (p_keep_hours IS NOT NULL AND p_keep_hours NOT BETWEEN 0 AND 87600) THEN
        RAISE EXCEPTION 'invalid history hours, batches or grace period' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'run maintenance in READ COMMITTED';
    END IF;
    IF p_batches=0 THEN
        -- Reuse the previous observed speed only while catching up.
        SELECT coalesce((SELECT next_chunk FROM aq.s1_compaction
                         WHERE singleton AND budget_hit),2500) INTO chunk;
    END IF;
    LOOP
        tick:=clock_timestamp();
        peak:=greatest(peak,chunk);
        rounds:=rounds+1;
        IF more_cold THEN
            trimmed:=aq.prune_s1_cold(p_keep_hours,chunk);
            COMMIT;
            more_cold:=trimmed=chunk;
            pruned_total:=pruned_total+trimmed;
        END IF;
        SELECT c.moved,c.next_pos INTO transferred,next_pos
        FROM aq._compact_s1_chunk(chunk,after_pos) c;
        COMMIT;
        moved_total:=moved_total+transferred;
        -- A short hinted scan never proves the earlier pages are empty.
        -- Revisit the prefix once without a cursor, including any skipped
        -- locks or physical positions reused by other transactions.
        EXIT WHEN transferred<chunk AND NOT more_cold AND after_pos IS NULL;
        after_pos:=CASE WHEN transferred=chunk AND p_batches=0 THEN next_pos END;
        IF p_batches>0 THEN
            EXIT WHEN rounds>=p_batches;
        ELSE
            -- 1,000..10,000 rows, with hysteresis to avoid oscillation.
            -- Include WAL flush and cold-body cost, not only DELETE time.
            cost_ms:=extract(epoch FROM clock_timestamp()-tick)*1000;
            IF cost_ms<45 THEN
                chunk:=least(10000,chunk*2);
            ELSIF cost_ms>120 THEN
                chunk:=greatest(1000,chunk/2);
            END IF;
            -- Soft limit checked between commits. Leave headroom for other
            -- work in the one-minute schedule. No count(*) or queue scans
            -- just to estimate demand. A busy or locked tail is retried.
            IF clock_timestamp()>=started+interval '40 seconds' OR rounds>=10000 THEN
                hit:=true;
                EXIT;
            END IF;
            PERFORM pg_sleep(least(0.01,greatest(0.001,cost_ms/10000.0))::double precision);
        END IF;
    END LOOP;
    PERFORM * FROM aq.retire_s1_history_hour(p_history_hours);
    COMMIT;
    PERFORM * FROM aq.retire_s1_day((p_history_hours+23)/24);
    IF p_batches=0 THEN
        INSERT INTO aq.s1_compaction(finished_at,elapsed_ms,batches,moved,pruned,peak_chunk,next_chunk,budget_hit)
        VALUES(clock_timestamp(),extract(epoch FROM clock_timestamp()-started)*1000,
               rounds,moved_total,pruned_total,peak,chunk,hit)
        ON CONFLICT(singleton) DO UPDATE SET
            finished_at=excluded.finished_at,elapsed_ms=excluded.elapsed_ms,batches=excluded.batches,
            moved=excluded.moved,pruned=excluded.pruned,peak_chunk=excluded.peak_chunk,
            next_chunk=excluded.next_chunk,budget_hit=excluded.budget_hit;
    END IF;
END
$$;
REVOKE ALL ON PROCEDURE aq.maintain_s1_recent(integer,integer,integer) FROM PUBLIC;

REVOKE ALL ON FUNCTION aq.expire_s1_index(integer),aq.compact_s1_history(integer) FROM PUBLIC;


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

-- A separate sparse control table keeps the hot quota ledger unchanged.
-- One timer per group. Only a due or already moving lane needs local state.

SET LOCAL search_path=pg_catalog,pg_temp;
CREATE TABLE IF NOT EXISTS aq.group_timer (
    group_key text COLLATE "C" PRIMARY KEY REFERENCES aq.quota(quota_key) ON DELETE CASCADE,
    after_seconds integer DEFAULT 3600 CHECK(after_seconds>=0),
    paused_at timestamptz
);
ALTER TABLE aq.group_timer ADD COLUMN IF NOT EXISTS scan_due timestamptz,
    ADD COLUMN IF NOT EXISTS scan_last bigint,
    ADD COLUMN IF NOT EXISTS wake_scan boolean NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS group_sleep_scan ON aq.group_timer(scan_due,group_key) WHERE scan_due IS NOT NULL;

CREATE OR REPLACE FUNCTION aq._schedule_group_scan() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    NEW.scan_due:=NEW.paused_at+make_interval(secs=>NEW.after_seconds);
    NEW.scan_last:=NULL;
    -- A later pause may reverse or postpone a partially completed wake.
    -- In that case revisit the already-cold routes before the next deadline.
    IF TG_OP='UPDATE' AND (OLD.wake_scan OR
            OLD.paused_at+make_interval(secs=>OLD.after_seconds)<=clock_timestamp())
            AND (NEW.scan_due IS NULL OR NEW.scan_due>clock_timestamp()) THEN
        NEW.wake_scan:=true;
        NEW.scan_due:=clock_timestamp();
    ELSE
        NEW.wake_scan:=false;
    END IF;
    RETURN NEW;
END
$$;
CREATE OR REPLACE TRIGGER group_sleep_policy BEFORE INSERT OR UPDATE OF paused_at,after_seconds
ON aq.group_timer FOR EACH ROW EXECUTE FUNCTION aq._schedule_group_scan();

-- A pre-0.8 pause has no recorded start. Start its hour at migration.
INSERT INTO aq.group_timer(group_key,paused_at)
SELECT q.quota_key,statement_timestamp() FROM aq.quota q WHERE q.group_state='PAUSED'
ON CONFLICT DO NOTHING;
ALTER TABLE aq.lane ADD COLUMN IF NOT EXISTS hibernate boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS waking boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS hibernate_due timestamptz,
    ADD COLUMN IF NOT EXISTS hibernate_run timestamptz;
CREATE INDEX IF NOT EXISTS lane_sleep_due ON aq.lane(hibernate_run,lane_id) WHERE hibernate_run IS NOT NULL;

-- Policy edits synchronously fence only routes currently being moved.
-- Keep this predicate separate from lane_sleep_due. A combined predicate
-- can make each due probe scan all sleeping lanes while statistics are stale.
CREATE INDEX IF NOT EXISTS lane_sleep_cold ON aq.lane(lane_id) WHERE hibernate;
CREATE OR REPLACE FUNCTION aq._fence_sleep_routes(p_key text) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM FROM aq.lane l WHERE l.hibernate_run IS NOT NULL
        AND l.quota_keys @> ARRAY[p_key] ORDER BY l.lane_id FOR UPDATE;
END
$$;

-- A resumed group accepts fresh work immediately, even before the
-- background cursor has reached this previously cold route. Publishers
-- keep KEY SHARE until commit. The wake cursor takes UPDATE before moving
-- the lane, so a concurrent insert using the old route is also restored.
CREATE OR REPLACE FUNCTION aq._still_cold(keys text[]) RETURNS boolean
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    RETURN EXISTS(SELECT FROM aq.group_timer s WHERE s.group_key=ANY(keys)
        AND s.paused_at+make_interval(secs=>s.after_seconds)<=clock_timestamp());
END
$$;

CREATE OR REPLACE FUNCTION aq._publish_cold(p_lane bigint) RETURNS boolean
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE accepted boolean; cold boolean;
BEGIN
    SELECT l.accepting,CASE WHEN l.hibernate THEN aq._still_cold(l.quota_keys) ELSE false END INTO accepted,cold FROM aq.lane l WHERE l.lane_id=p_lane FOR KEY SHARE;
    IF NOT accepted THEN
        RAISE EXCEPTION 'lane % is closed to publishing',p_lane USING ERRCODE='55000';
    END IF;
    RETURN coalesce(cold,false);
END
$$;

-- The membership trigger and the control API already serialize policy edits.
-- The actual route is only changed under an exclusive lock on this lane.
CREATE OR REPLACE FUNCTION aq._schedule_lane_sleep() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE t timestamptz:=clock_timestamp();
BEGIN
    SELECT min(s.paused_at+make_interval(secs=>s.after_seconds))
    INTO NEW.hibernate_due FROM aq.group_timer s
    WHERE s.group_key=ANY(NEW.quota_keys) AND s.paused_at IS NOT NULL AND s.after_seconds IS NOT NULL;
    -- Future deadlines live exclusively on group_timer. A newly attached
    -- member of an already scanned group schedules itself immediately.
    IF NEW.hibernate_due>t THEN NEW.hibernate_due:=NULL; END IF;
    IF NEW.hibernate AND NEW.hibernate_due IS NULL THEN
        NEW.hibernate:=false;
        NEW.waking:=true;
        NEW.hibernate_run:=t;
    ELSIF NOT NEW.hibernate AND NOT NEW.waking THEN
        NEW.hibernate_run:=NEW.hibernate_due;
    END IF;
    RETURN NEW;
END
$$;
CREATE OR REPLACE TRIGGER sleep_insert BEFORE INSERT ON aq.lane
FOR EACH ROW WHEN (cardinality(NEW.quota_keys)>0 OR NEW.hibernate OR NEW.hibernate_due IS NOT NULL)
EXECUTE FUNCTION aq._schedule_lane_sleep();
CREATE OR REPLACE TRIGGER sleep_policy BEFORE UPDATE OF quota_keys,hibernate_due ON aq.lane
FOR EACH ROW EXECUTE FUNCTION aq._schedule_lane_sleep();

-- Writing the deadline column invokes the same aggregate rule for overlapping
-- groups and for membership changes. A resume can cancel an unfinished pass.
CREATE OR REPLACE FUNCTION aq._pause_timer(p_key text,paused boolean) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    INSERT INTO aq.group_timer(group_key,paused_at) VALUES(p_key,CASE WHEN paused THEN clock_timestamp() END)
        ON CONFLICT(group_key) DO UPDATE SET paused_at=excluded.paused_at;
    UPDATE aq.lane l SET hibernate_due=NULL WHERE l.hibernate_run IS NOT NULL
        AND l.quota_keys @> ARRAY[p_key];
END
$$;
-- A pre-upgrade pending pause might have a future lane deadline.
UPDATE aq.group_timer SET paused_at=paused_at WHERE paused_at IS NOT NULL;
UPDATE aq.lane SET hibernate_due=NULL WHERE hibernate_run>clock_timestamp() AND NOT hibernate;

CREATE OR REPLACE FUNCTION aq.set_group_hibernation(p_key text,p_after interval DEFAULT interval '1 hour')
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE secs numeric:=extract(epoch FROM p_after); state_now text;
BEGIN
    IF p_after IS NOT NULL AND (NOT isfinite(p_after) OR extract(month FROM p_after)<>0
       OR extract(year FROM p_after)<>0 OR secs NOT BETWEEN 0 AND 2147483647 OR secs<>trunc(secs)) THEN
        RAISE EXCEPTION 'expected nonnegative whole seconds, or NULL to disable' USING ERRCODE='22023';
    END IF;
    PERFORM aq._group_admin();
    SELECT group_state INTO state_now FROM aq.quota WHERE quota_key=p_key;
    IF state_now IS NULL THEN RAISE EXCEPTION 'unknown group %',p_key USING ERRCODE='22023'; END IF;
    IF state_now='CANCELLED' THEN RAISE EXCEPTION 'cancelled group' USING ERRCODE='55000'; END IF;
    INSERT INTO aq.group_timer AS g(group_key,after_seconds) VALUES(p_key,secs::integer)
    ON CONFLICT(group_key) DO UPDATE SET after_seconds=excluded.after_seconds
        WHERE g.after_seconds IS DISTINCT FROM excluded.after_seconds;
    IF FOUND AND state_now='PAUSED' THEN
        PERFORM aq._fence_sleep_routes(p_key);
        UPDATE aq.lane l SET hibernate_due=NULL WHERE l.hibernate_run IS NOT NULL
            AND l.quota_keys @> ARRAY[p_key];
    END IF;
END
$$;

CREATE OR REPLACE VIEW aq.group_hibernation AS
SELECT q.quota_key AS group_key,q.group_state AS state,
       CASE WHEN s.group_key IS NULL THEN 3600 ELSE s.after_seconds END AS after_seconds,
       s.paused_at,s.paused_at+make_interval(secs=>s.after_seconds) AS due_at,
       CASE WHEN q.group_state='PAUSED' AND s.paused_at+make_interval(secs=>s.after_seconds)<=statement_timestamp()
                 THEN CASE WHEN a.lanes=a.sleeping AND s.scan_due IS NULL THEN 'HIBERNATED' ELSE 'HIBERNATING' END
            WHEN a.restoring OR (s.wake_scan AND a.sleeping>0) THEN 'RESUMING' ELSE q.group_state END AS phase,
       a.lanes,a.sleeping,a.pending
FROM aq.quota q LEFT JOIN aq.group_timer s ON s.group_key=q.quota_key
CROSS JOIN LATERAL (
    SELECT count(*) AS lanes,count(*) FILTER(WHERE l.hibernate AND l.hibernate_run IS NULL) AS sleeping,
           count(*) FILTER(WHERE l.hibernate_run<=statement_timestamp() OR (s.wake_scan AND l.hibernate) OR
               (NOT l.hibernate AND s.paused_at+make_interval(secs=>s.after_seconds)<=statement_timestamp())) AS pending,
           bool_or(l.waking) AS restoring
    FROM aq.lane l WHERE l.quota_keys @> ARRAY[q.quota_key]
) a WHERE q.group_state IS NOT NULL;

-- Discover at most 256 new lanes per transaction, only after the deadline.
-- Admin changes are serialized with cursor advancement. Never SKIP LOCKED
-- here: advancing past a skipped member could lose a long pause permanently.
CREATE OR REPLACE FUNCTION aq._discover_group_sleep(t timestamptz) RETURNS boolean
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET plan_cache_mode=force_custom_plan
SET enable_bitmapscan=on SET enable_seqscan=on AS $$
DECLARE timer aq.group_timer%ROWTYPE; high bigint; n integer;
BEGIN
    IF NOT EXISTS(SELECT FROM aq.group_timer WHERE scan_due<=t)
       OR NOT pg_try_advisory_xact_lock(1634828657,7) THEN RETURN false; END IF;
    LOOP
        SELECT * INTO timer FROM aq.group_timer WHERE scan_due<=t
            ORDER BY scan_due,group_key LIMIT 1 FOR UPDATE;
        IF NOT FOUND THEN RETURN false; END IF;
        WITH candidates AS MATERIALIZED (
            SELECT l.lane_id FROM aq.lane l
            WHERE (timer.scan_last IS NULL OR l.lane_id>timer.scan_last)
              AND l.quota_keys @> ARRAY[timer.group_key]
              AND (NOT timer.wake_scan OR l.hibernate)
              -- A different deadline can mature during a multi-slice wake.
              -- Recheck that route before advancing a freeze cursor past it.
              AND (l.hibernate_run IS NULL OR (NOT timer.wake_scan AND l.waking))
            ORDER BY l.lane_id LIMIT 256 FOR UPDATE
        ), staged AS (
            -- Re-freeze a previously cold lane after an interrupted wake.
            -- It may now have hot rows published between resume and pause.
            UPDATE aq.lane l SET hibernate_due=timer.scan_due,
                hibernate_run=CASE WHEN NOT timer.wake_scan THEN timer.scan_due END
            FROM candidates c WHERE l.lane_id=c.lane_id RETURNING l.lane_id
        )
        SELECT max(lane_id),count(*) INTO high,n FROM staged;
        UPDATE aq.group_timer SET scan_due=CASE WHEN n=256 THEN timer.scan_due
                WHEN timer.wake_scan THEN timer.paused_at+make_interval(secs=>timer.after_seconds) END,
            wake_scan=(n=256 AND timer.wake_scan),
            scan_last=CASE WHEN n=256 THEN high END WHERE group_key=timer.group_key;
        IF n>0 THEN RETURN true; END IF;
    END LOOP;
END
$$;

-- Route flips take the same lock as a membership change. Later slices use
-- NO KEY UPDATE so publishing directly to the chosen index stays concurrent.
-- Only pending rows are parked. A later restore never alters issuance,
-- scheduling, expiration, idempotency or ACK fields.
CREATE OR REPLACE FUNCTION aq.maintain_groups(p_limit integer DEFAULT 1000)
RETURNS TABLE(lane_id bigint,phase text,changed integer)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET enable_seqscan=off SET enable_bitmapscan=off SET enable_hashjoin=off SET enable_mergejoin=off
SET plan_cache_mode=force_generic_plan AS $$
DECLARE
    rec aq.lane%ROWTYPE;
    t timestamptz:=clock_timestamp();
    freezing boolean;
    more boolean:=false;
    n integer;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'expected a slice size of 1..10000' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'maintenance requires READ COMMITTED' USING ERRCODE='0A000';
    END IF;
    -- Refill near the end of a page. A small set of continuously busy
    -- or skipped lanes must not hold up discovery of the next page.
    IF EXISTS(SELECT FROM aq.group_timer WHERE scan_due<=t)
       AND NOT EXISTS(SELECT FROM aq.lane WHERE hibernate_run<=t OFFSET 16) THEN
        PERFORM aq._discover_group_sleep(t);
        t:=clock_timestamp();
    END IF;
    SELECT l.* INTO rec FROM aq.lane l WHERE l.hibernate_run<=t
        ORDER BY l.hibernate_run,l.lane_id LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
    IF NOT FOUND THEN RETURN; END IF;
    lane_id:=rec.lane_id;
    freezing:=coalesce(rec.hibernate_due<=t,false);
    IF freezing AND NOT rec.hibernate THEN
        PERFORM FROM aq.lane l WHERE l.lane_id=rec.lane_id FOR UPDATE;
        UPDATE aq.lane l SET hibernate=true,waking=false WHERE l.lane_id=rec.lane_id;
    END IF;
    changed:=0;
    IF freezing THEN
        IF changed<p_limit THEN
            WITH pick AS MATERIALIZED (
                SELECT ctid FROM aq.s1_job WHERE s1_job.lane_id=rec.lane_id AND NOT hibernated AND scheduled_at IS NULL AND receipt IS NULL AND NOT expired AND NOT trimmed
                LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
            )
            UPDATE aq.s1_job j SET hibernated=true FROM pick
            WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
            GET DIAGNOSTICS n=ROW_COUNT;
            changed:=changed+n;
            IF changed=p_limit OR (NOT more AND EXISTS (
                SELECT FROM aq.s1_job WHERE s1_job.lane_id=rec.lane_id AND NOT hibernated AND scheduled_at IS NULL AND receipt IS NULL AND NOT expired AND NOT trimmed
            )) THEN more:=true; END IF;
        END IF;
        IF changed<p_limit THEN
            WITH pick AS MATERIALIZED (
                SELECT ctid FROM aq.s1_job WHERE s1_job.lane_id=rec.lane_id AND NOT hibernated AND scheduled_at IS NOT NULL AND receipt IS NULL AND NOT expired AND NOT trimmed
                LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
            )
            UPDATE aq.s1_job j SET hibernated=true FROM pick
            WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
            GET DIAGNOSTICS n=ROW_COUNT;
            changed:=changed+n;
            IF changed=p_limit OR (NOT more AND EXISTS (
                SELECT FROM aq.s1_job WHERE s1_job.lane_id=rec.lane_id AND NOT hibernated AND scheduled_at IS NOT NULL AND receipt IS NULL AND NOT expired AND NOT trimmed
            )) THEN more:=true; END IF;
        END IF;
        IF changed<p_limit AND to_regclass('aq.once_block') IS NOT NULL THEN
            IF changed<p_limit THEN
                WITH pick AS MATERIALIZED (
                    SELECT ctid FROM aq.once_block WHERE once_block.lane_id=rec.lane_id AND NOT hibernated AND scheduled_at IS NULL AND next_offset<item_count
                    LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
                )
                UPDATE aq.once_block j SET hibernated=true FROM pick
                WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
                GET DIAGNOSTICS n=ROW_COUNT;
                changed:=changed+n;
                IF changed=p_limit OR (NOT more AND EXISTS (
                    SELECT FROM aq.once_block WHERE once_block.lane_id=rec.lane_id AND NOT hibernated AND scheduled_at IS NULL AND next_offset<item_count
                )) THEN more:=true; END IF;
            END IF;
            IF changed<p_limit THEN
                WITH pick AS MATERIALIZED (
                    SELECT ctid FROM aq.once_block WHERE once_block.lane_id=rec.lane_id AND NOT hibernated AND scheduled_at IS NOT NULL AND NOT schedule_expired AND NOT trimmed AND next_offset<item_count
                    LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
                )
                UPDATE aq.once_block j SET hibernated=true FROM pick
                WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
                GET DIAGNOSTICS n=ROW_COUNT;
                changed:=changed+n;
                IF changed=p_limit OR (NOT more AND EXISTS (
                    SELECT FROM aq.once_block WHERE once_block.lane_id=rec.lane_id AND NOT hibernated AND scheduled_at IS NOT NULL AND NOT schedule_expired AND NOT trimmed AND next_offset<item_count
                )) THEN more:=true; END IF;
            END IF;
            IF changed<p_limit THEN
                WITH pick AS MATERIALIZED (
                    SELECT ctid FROM aq.once_job WHERE once_job.lane_id=rec.lane_id AND NOT hibernated AND receipt IS NULL
                    LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
                )
                UPDATE aq.once_job j SET hibernated=true FROM pick
                WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
                GET DIAGNOSTICS n=ROW_COUNT;
                changed:=changed+n;
                IF changed=p_limit OR (NOT more AND EXISTS (
                    SELECT FROM aq.once_job WHERE once_job.lane_id=rec.lane_id AND NOT hibernated AND receipt IS NULL
                )) THEN more:=true; END IF;
            END IF;
            IF changed<p_limit THEN
                WITH pick AS MATERIALIZED (
                    SELECT ctid FROM aq.job WHERE job.lane_id=rec.lane_id AND NOT hibernated
                    LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
                )
                UPDATE aq.job j SET hibernated=true FROM pick
                WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
                GET DIAGNOSTICS n=ROW_COUNT;
                changed:=changed+n;
                IF changed=p_limit OR (NOT more AND EXISTS (
                    SELECT FROM aq.job WHERE job.lane_id=rec.lane_id AND NOT hibernated
                )) THEN more:=true; END IF;
            END IF;
            IF changed<p_limit THEN
                WITH pick AS MATERIALIZED (
                    SELECT ctid FROM aq.pack_state WHERE pack_state.lane_id=rec.lane_id AND NOT hibernated
                    LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
                )
                UPDATE aq.pack_state j SET hibernated=true FROM pick
                WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
                GET DIAGNOSTICS n=ROW_COUNT;
                changed:=changed+n;
                IF changed=p_limit OR (NOT more AND EXISTS (
                    SELECT FROM aq.pack_state WHERE pack_state.lane_id=rec.lane_id AND NOT hibernated
                )) THEN more:=true; END IF;
            END IF;
        END IF;
    ELSE
        IF changed<p_limit THEN
            WITH pick AS MATERIALIZED (
                SELECT ctid FROM aq.s1_job WHERE s1_job.lane_id=rec.lane_id AND hibernated
                LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
            )
            UPDATE aq.s1_job j SET hibernated=false FROM pick
            WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
            GET DIAGNOSTICS n=ROW_COUNT;
            changed:=changed+n;
            IF changed=p_limit OR (NOT more AND EXISTS (
                SELECT FROM aq.s1_job WHERE s1_job.lane_id=rec.lane_id AND hibernated
            )) THEN more:=true; END IF;
        END IF;
        IF changed<p_limit AND to_regclass('aq.once_block') IS NOT NULL THEN
            IF changed<p_limit THEN
                WITH pick AS MATERIALIZED (
                    SELECT ctid FROM aq.once_block WHERE once_block.lane_id=rec.lane_id AND hibernated
                    LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
                )
                UPDATE aq.once_block j SET hibernated=false FROM pick
                WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
                GET DIAGNOSTICS n=ROW_COUNT;
                changed:=changed+n;
                IF changed=p_limit OR (NOT more AND EXISTS (
                    SELECT FROM aq.once_block WHERE once_block.lane_id=rec.lane_id AND hibernated
                )) THEN more:=true; END IF;
            END IF;
            IF changed<p_limit THEN
                WITH pick AS MATERIALIZED (
                    SELECT ctid FROM aq.once_job WHERE once_job.lane_id=rec.lane_id AND hibernated
                    LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
                )
                UPDATE aq.once_job j SET hibernated=false FROM pick
                WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
                GET DIAGNOSTICS n=ROW_COUNT;
                changed:=changed+n;
                IF changed=p_limit OR (NOT more AND EXISTS (
                    SELECT FROM aq.once_job WHERE once_job.lane_id=rec.lane_id AND hibernated
                )) THEN more:=true; END IF;
            END IF;
            IF changed<p_limit THEN
                WITH pick AS MATERIALIZED (
                    SELECT ctid FROM aq.job WHERE job.lane_id=rec.lane_id AND hibernated
                    LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
                )
                UPDATE aq.job j SET hibernated=false FROM pick
                WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
                GET DIAGNOSTICS n=ROW_COUNT;
                changed:=changed+n;
                IF changed=p_limit OR (NOT more AND EXISTS (
                    SELECT FROM aq.job WHERE job.lane_id=rec.lane_id AND hibernated
                )) THEN more:=true; END IF;
            END IF;
            IF changed<p_limit THEN
                WITH pick AS MATERIALIZED (
                    SELECT ctid FROM aq.pack_state WHERE pack_state.lane_id=rec.lane_id AND hibernated
                    LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
                )
                UPDATE aq.pack_state j SET hibernated=false FROM pick
                WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
                GET DIAGNOSTICS n=ROW_COUNT;
                changed:=changed+n;
                IF changed=p_limit OR (NOT more AND EXISTS (
                    SELECT FROM aq.pack_state WHERE pack_state.lane_id=rec.lane_id AND hibernated
                )) THEN more:=true; END IF;
            END IF;
        END IF;
    END IF;
    -- Rotate by DB time across lanes. If SKIP LOCKED skipped an eligible
    -- row the nonlocking existence check kept this lane on the work list.
    IF more THEN
        phase:=CASE WHEN freezing THEN 'HIBERNATING' ELSE 'RESUMING' END;
        UPDATE aq.lane l SET hibernate_run=clock_timestamp() WHERE l.lane_id=rec.lane_id;
    ELSE
        phase:=CASE WHEN freezing THEN 'HIBERNATED' ELSE 'ACTIVE' END;
        UPDATE aq.lane l SET hibernate_run=CASE WHEN NOT freezing THEN rec.hibernate_due END,
            waking=false WHERE l.lane_id=rec.lane_id;
    END IF;
    RETURN NEXT;
END
$$;

-- Standalone CALL only. Do not wrap in an outer transaction. Each step
-- commits independently so foreground workers can use newly restored data.
CREATE OR REPLACE PROCEDURE aq.run_group_maintenance(p_limit integer DEFAULT 1000,p_steps integer DEFAULT 16,p_gap_ms integer DEFAULT 3)
LANGUAGE plpgsql AS $$
DECLARE i integer; moved integer; idle boolean; budget integer;
BEGIN
    IF p_steps IS NULL OR p_steps NOT BETWEEN 1 AND 10000 OR p_gap_ms IS NULL OR p_gap_ms NOT BETWEEN 0 AND 1000 THEN
        RAISE EXCEPTION 'expected 1..10000 steps and a 0..1000 ms gap' USING ERRCODE='22023';
    END IF;
    FOR i IN 1..p_steps LOOP
        -- Sparse groups should not pay a commit plus a sleep per lane.
        -- Retain the original row budget per commit. Cap route locks even
        -- when every lane is empty or all candidate jobs are locked.
        budget:=p_limit;
        FOR route IN 1..32 LOOP
            SELECT g.changed INTO moved FROM aq.maintain_groups(budget) g;
            idle:=NOT FOUND;
            EXIT WHEN idle;
            budget:=budget-moved;
            EXIT WHEN budget=0;
        END LOOP;
        COMMIT;
        EXIT WHEN idle;
        IF p_gap_ms>0 AND i<p_steps THEN PERFORM pg_catalog.pg_sleep(p_gap_ms/1000.0); END IF;
    END LOOP;
END
$$;
REVOKE ALL ON TABLE aq.group_timer,aq.group_hibernation FROM PUBLIC;
REVOKE ALL ON FUNCTION aq._publish_cold(bigint),aq._still_cold(text[]),aq._schedule_lane_sleep(),
    aq._schedule_group_scan(),aq._discover_group_sleep(timestamptz),aq._fence_sleep_routes(text),
    aq._pause_timer(text,boolean),aq.set_group_hibernation(text,interval),
    aq.maintain_groups(integer) FROM PUBLIC;
REVOKE ALL ON PROCEDURE aq.run_group_maintenance(integer,integer,integer) FROM PUBLIC;
\if :had_cron
-- Install in the target DB. Only top-level CALLs can commit between chunks.
-- No SECURITY DEFINER, no arbitrary SQL from queue data or role names.

SET LOCAL search_path=pg_catalog,pg_temp;
DO $check$
BEGIN
    IF to_regprocedure('aq.s1_put(bigint,uuid,bytea,timestamptz,interval)') IS NULL
       OR to_regprocedure('aq.run_group_maintenance(integer,integer,integer)') IS NULL
       OR to_regprocedure('aq.maintain_s1_recent(integer,integer,integer)') IS NULL
       OR (to_regclass('aq.once_block') IS NOT NULL AND
           to_regprocedure('aq.retire_schedule_hour(integer,integer)') IS NULL) THEN
        RAISE EXCEPTION 'Install the full or S1 queue and upgrade to 0.10 first';
    END IF;
END
$check$;

CREATE OR REPLACE PROCEDURE aq.cron_groups()
LANGUAGE plpgsql AS $$
BEGIN
    -- Avoid starting the write path for an empty timer index.
    IF EXISTS (SELECT FROM aq.lane WHERE hibernate_run <= statement_timestamp())
       OR EXISTS (SELECT FROM aq.group_timer WHERE scan_due<=statement_timestamp()) THEN
        PERFORM pg_catalog.set_config('lock_timeout','250ms',false);
        CALL aq.run_group_maintenance(256,64,3);
    END IF;
END
$$;

-- Find expired leases by deadline, not by walking a million mostly empty
-- lanes. The extra indexes cover only expiring legacy leases. No S1 or
-- at-most-once block write maintains them.
DO $legacy$
BEGIN
    IF to_regclass('aq.job') IS NOT NULL THEN
        CREATE INDEX IF NOT EXISTS job_deadline ON aq.job(expires_at) WHERE expires_at IS NOT NULL;
        CREATE INDEX IF NOT EXISTS pack_deadline ON aq.pack_state(expires_at) WHERE expires_at IS NOT NULL;
    END IF;
END
$legacy$;

CREATE OR REPLACE PROCEDURE aq.cron_legacy()
LANGUAGE plpgsql AS $$
DECLARE
    cutoff timestamptz:=clock_timestamp();
    n integer;
    m integer;
BEGIN
    LOOP
        WITH expired AS MATERIALIZED (
            SELECT lane_id,job_id FROM aq.job
            WHERE expires_at<=cutoff AND (visible_at<=cutoff OR generation=0)
            ORDER BY expires_at LIMIT 2000 FOR UPDATE SKIP LOCKED
        )
        DELETE FROM aq.job j USING expired d WHERE (j.lane_id,j.job_id)=(d.lane_id,d.job_id);
        GET DIAGNOSTICS n=ROW_COUNT;
        COMMIT;
        WITH expired AS MATERIALIZED (
            SELECT lane_id,pack_id FROM aq.pack_state
            WHERE expires_at<=cutoff AND (lease_until IS NULL OR lease_until<=cutoff)
            ORDER BY expires_at LIMIT 2000 FOR UPDATE SKIP LOCKED
        )
        DELETE FROM aq.pack_state p USING expired d WHERE (p.lane_id,p.pack_id)=(d.lane_id,d.pack_id);
        GET DIAGNOSTICS m=ROW_COUNT;
        COMMIT;
        EXIT WHEN (n<2000 AND m<2000) OR clock_timestamp()>=cutoff+interval '3 seconds';
        PERFORM pg_sleep(0.002);
    END LOOP;
END
$$;

CREATE OR REPLACE PROCEDURE aq.cron_maintenance(
    p_keep integer,p_ahead integer,p_history integer,p_batches integer
)
LANGUAGE plpgsql AS $$
DECLARE all_modes boolean:=pg_catalog.to_regclass('aq.once_block') IS NOT NULL;
BEGIN
    IF p_keep IS NULL OR p_keep NOT BETWEEN 0 AND 87600 OR p_ahead IS NULL OR p_ahead NOT BETWEEN 1 AND 168
       OR p_history IS NULL OR (p_history<>0 AND p_history NOT BETWEEN 24 AND 876000)
       OR p_batches IS NULL OR p_batches NOT BETWEEN 0 AND 10000 THEN
        RAISE EXCEPTION 'Invalid retention configuration';
    END IF;
    PERFORM pg_catalog.set_config('lock_timeout','250ms',false);
    PERFORM pg_catalog.set_config('search_path','pg_catalog,pg_temp',false);
    IF all_modes THEN
        PERFORM aq.prepare_ttl_hours(clock_timestamp(),p_ahead);
        COMMIT;
        PERFORM aq.prepare_schedule_hours(clock_timestamp(),p_ahead);
        COMMIT;
    END IF;
    PERFORM aq.prepare_s1_hours(clock_timestamp(),p_ahead);
    COMMIT;
    IF all_modes THEN
        PERFORM aq.expire_schedule_index(5000);
        COMMIT;
        PERFORM FROM aq.retire_schedule_hour(p_keep);
        COMMIT;
        PERFORM FROM aq.retire_ttl_hour(p_keep);
        COMMIT;
        PERFORM aq.prune_inline_ttl(p_keep);
        COMMIT;
        CALL aq.cron_legacy();
        COMMIT;
    END IF;
    IF p_batches=0 THEN
        CALL aq.maintain_s1_bodies(p_keep,p_history=0);
    ELSE
        PERFORM aq.expire_s1_index(5000);
        COMMIT;
        PERFORM FROM aq.retire_s1_hour(p_keep);
        COMMIT;
        IF p_history=0 THEN PERFORM aq.prune_s1_cold(p_keep); END IF;
    END IF;
    IF p_history>0 THEN
        CALL aq.maintain_s1_recent(p_history,p_batches,p_keep);
    END IF;
END
$$;
REVOKE ALL ON PROCEDURE aq.cron_maintenance(integer,integer,integer,integer),
    aq.cron_legacy(),aq.cron_groups() FROM PUBLIC;
\endif
\if :full_install
INSERT INTO aq.job(lane_id,job_id,payload,expires_at,visible_at,generation,hibernated)
    OVERRIDING SYSTEM VALUE SELECT lane_id,job_id,payload,expires_at,visible_at,generation,hibernated FROM aq_old_job;
SELECT setval('aq.job_job_id_seq',last_value,is_called) FROM aq_old_seq;
\endif
DO $verify$
DECLARE r record;
BEGIN
    FOR r IN SELECT * FROM aq_restore_acl LOOP EXECUTE r.ddl; END LOOP;
    IF EXISTS (SELECT FROM aq_old_functions WHERE to_regprocedure(target) IS NULL) OR
       EXISTS (SELECT FROM pg_attribute a JOIN pg_class c ON c.oid=a.attrelid
          WHERE c.relnamespace='aq'::regnamespace AND a.attname IN ('lane_id','last_lane')
          AND a.atttypid<>'bigint'::regtype) THEN
        RAISE EXCEPTION 'Incomplete BIGINT migration';
    END IF;
END
$verify$;
COMMIT;
