-- Read-only storage inspection. Run as the queue owner on the writer.
-- Group child partitions under the parent, including TOAST and all indexes.
-- Row counts are PostgreSQL estimates and can lag immediately after bulk work.
WITH allocated AS (
    SELECT coalesce(pg_partition_root(c.oid)::regclass,c.oid::regclass) AS family,
           pg_table_size(c.oid) AS data_bytes,pg_indexes_size(c.oid) AS index_bytes,
           st.n_live_tup,st.n_dead_tup,st.last_autovacuum
    FROM pg_class c LEFT JOIN pg_stat_user_tables st ON st.relid=c.oid
    WHERE c.relnamespace='aq'::regnamespace AND c.relkind='r'
)
SELECT family,count(*) AS relations,pg_size_pretty(sum(data_bytes)) AS table_and_toast,
       pg_size_pretty(sum(index_bytes)) AS indexes,
       sum(n_live_tup) AS live_estimate,sum(n_dead_tup) AS reclaimable_estimate,
       max(last_autovacuum) AS last_autovacuum
FROM allocated GROUP BY family ORDER BY sum(data_bytes+index_bytes) DESC;

-- Bounded probes. A NULL timestamp means the corresponding index is empty.
SELECT (SELECT min(closed_at) FROM aq.shared_event WHERE closed_at IS NOT NULL) AS oldest_closed,
       (SELECT min(ack_due_at) FROM aq.consumer_delivery WHERE state='inflight') AS first_ack_due,
       (SELECT min(ack_due_at) FROM aq.consumer_pack WHERE state='inflight') AS first_pack_ack_due,
       (SELECT min(closed_hour) FROM aq.s1_history_hour) AS oldest_s1_history,
       (SELECT min(starts_at) FROM aq.s1_hour) AS oldest_s1_body;
