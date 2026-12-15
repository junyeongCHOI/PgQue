-- Independent short calls, not a single transaction.
\set ON_ERROR_STOP on
\set AUTOCOMMIT on
\if :{?keep_hours}
\else
  DO $$ BEGIN RAISE EXCEPTION 'Pass -v keep_hours=N (grace period after expiration hour)'; END $$;
\endif
\if :{?ahead_hours}
\else
  \set ahead_hours 6
\endif
-- A supplied legacy day count takes precedence only if hours were omitted.
\if :{?history_batches}
\else
  \set history_batches 0
\endif
\if :{?history_hours}
  \if :{?history_days}
    DO $$ BEGIN RAISE EXCEPTION 'Choose history_hours or history_days'; END $$;
  \endif
\else
  \if :{?history_days}
    SELECT :'history_days'::integer*24 AS history_hours \gset
  \else
    \set history_hours 24
  \endif
\endif
SELECT :'history_hours'::integer=0 AS keep_all_ids, :'history_batches'::integer=0 AS adaptive,
    :'keep_hours'::integer BETWEEN 0 AND 87600 AND :'ahead_hours'::integer BETWEEN 1 AND 168
    AND (:'history_hours'::integer=0 OR :'history_hours'::integer BETWEEN 24 AND 876000)
    AND :'history_batches'::integer BETWEEN 0 AND 10000 AS valid_s1_maintenance \gset
\if :valid_s1_maintenance
\else
  DO $$ BEGIN RAISE EXCEPTION 'Invalid grace, preallocation, history duration or batch count'; END $$;
\endif
SET lock_timeout='1s';
SELECT aq.prepare_s1_hours(clock_timestamp(), :'ahead_hours'::integer) AS new_single_partitions;
\if :adaptive
  CALL aq.maintain_s1_bodies(:'keep_hours'::integer, :'keep_all_ids'::boolean);
\else
  SELECT aq.expire_s1_index(5000) AS expired_singles;
  SELECT * FROM aq.retire_s1_hour(:'keep_hours'::integer);
  \if :keep_all_ids
    SELECT aq.prune_s1_cold(:'keep_hours'::integer) AS pruned_singles;
  \endif
\endif
\if :keep_all_ids
\else
  CALL aq.maintain_s1_recent(:'history_hours'::integer, :'history_batches'::integer, :'keep_hours'::integer);
\endif
CALL aq.run_consumer_maintenance(:'history_hours'::integer);
RESET lock_timeout;
-- Also used by maintain.sql. Never keep a transaction across slices.
CALL aq.run_group_maintenance(256,64,3);
