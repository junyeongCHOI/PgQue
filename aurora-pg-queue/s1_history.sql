-- No scheduled task is installed. Each maintenance run can compact closed
-- records and retire a whole UTC hour (default protection: 24 complete hours).
-- The active PK serializes all writers. A new writer must also check every
-- applicable history partition AFTER winning the active PK (see s1_put).
BEGIN;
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
COMMIT;
