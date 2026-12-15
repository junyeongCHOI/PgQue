-- psql -X -v keep_hours=1 -v ahead_hours=6 -f maintain.sql
-- One invocation prepares hours, retires one eligible partition or protects
-- up to 500 outstanding rows, and prunes up to 500 inline fallback rows.
-- Intentionally do not supply an implicit retention period.
\set ON_ERROR_STOP on
\set AUTOCOMMIT on
\if :{?keep_hours}
\else
  DO $$ BEGIN RAISE EXCEPTION 'Pass -v keep_hours=N to choose retention after the expiration hour'; END $$;
\endif
\if :{?ahead_hours}
\else
  \set ahead_hours 6
\endif
SET lock_timeout='1s';
SELECT aq.prepare_ttl_hours(clock_timestamp(), :'ahead_hours'::integer) AS new_partitions;
SELECT * FROM aq.retire_ttl_hour(:'keep_hours'::integer);
SELECT aq.prune_inline_ttl(:'keep_hours'::integer) AS trimmed_inline;
SELECT aq.prepare_schedule_hours(clock_timestamp(), :'ahead_hours'::integer) AS new_schedule_partitions;
SELECT aq.expire_schedule_index(5000) AS expired_scheduled_blocks;
SELECT * FROM aq.retire_schedule_hour(:'keep_hours'::integer);
RESET lock_timeout;
\ir maintain-s1.sql
CALL aq.maintain_legacy_history(:'history_hours'::integer, :'keep_hours'::integer);
