\set ON_ERROR_STOP on
-- Fresh DB only. Each module manages its own transaction.
\ir quota.sql
\ir queue.sql
\ir pack.sql
\ir reserve.sql
\ir worker_turn.sql
\ir ttl.sql
\ir once.sql
\ir once_batch.sql
\ir fast_single.sql
\ir schedule_storage.sql
\ir blocks.sql
\ir scheduled.sql
\ir solo.sql
\ir scale_quota.sql
\ir scale.sql
\ir ttl_maintenance.sql
\ir schedule_maintenance.sql

\ir s1-modules.sql
\ir legacy_cleanup.sql
\ir legacy-policy.sql
INSERT INTO aq.legacy_retention(enabled) VALUES (true) ON CONFLICT DO NOTHING;
