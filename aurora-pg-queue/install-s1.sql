-- Minimal standalone installation for a NEW database. Run with psql.
\set ON_ERROR_STOP on
\ir quota.sql
BEGIN;
CREATE TABLE aq.lane(lane_id bigint PRIMARY KEY,quota_keys text[] NOT NULL DEFAULT ARRAY[]::text[]);
REVOKE ALL ON TABLE aq.lane FROM PUBLIC;
CREATE FUNCTION aq.shard_for(id uuid) RETURNS integer
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT pg_catalog.get_byte(pg_catalog.sha256(pg_catalog.uuid_send(id)),0) & 15
$$;
COMMIT;
\ir scale_quota.sql
\ir s1-modules.sql
