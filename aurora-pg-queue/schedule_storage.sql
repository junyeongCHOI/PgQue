-- Body storage is immutable until DROP. The small block / receipt ledger is
-- separate so a dispatch never rewrites an array or changes its partition key.
BEGIN;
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
COMMIT;
