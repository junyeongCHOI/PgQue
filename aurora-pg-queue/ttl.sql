-- Payloads only. UUID ownership, dispatch and terminal states outlive a partition.
BEGIN;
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
COMMIT;
