-- Upgrade stock 0.10 through 0.12 (BIGINT) full or S1 to 0.13.
-- Quiesce producers, workers and management calls while installing the modules.
-- Building the initial cleanup indexes can take write locks on existing tables.
-- Idempotent modules own their transactions. Start new clients only after
-- the final module succeeds. Does not rewrite messages or replace cron jobs.
\set ON_ERROR_STOP on
\ir schema-guard.sql
DO $preflight$
BEGIN
    IF to_regprocedure('aq.s1_put(bigint,uuid,bytea,timestamptz,interval)') IS NULL
       OR to_regprocedure('aq.configure_group_scale(text,integer)') IS NULL
       OR to_regclass('aq.group_timer') IS NULL THEN
        RAISE EXCEPTION 'Install or upgrade the aq schema to 0.10 as owner first';
    END IF;
END
$preflight$;
\ir consumer-modules.sql
\ir s1_batch.sql
SELECT to_regclass('aq.once_block') IS NOT NULL AS aq_full \gset
\if :aq_full
\ir once_batch.sql
\ir blocks.sql
\ir scheduled.sql
\ir legacy_cleanup.sql
\ir legacy-policy.sql
INSERT INTO aq.legacy_retention(enabled) VALUES(false) ON CONFLICT DO NOTHING;
\endif
SELECT to_regprocedure('aq.cron_maintenance(integer,integer,integer,integer)') IS NOT NULL AS aq_has_cron \gset
\if :aq_has_cron
\ir cron-maintenance.sql
\endif
