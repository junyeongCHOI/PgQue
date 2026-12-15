-- Executed by the official PostgreSQL entrypoint on a fresh data volume.
\getenv keep_hours AQ_KEEP_HOURS
\getenv ahead_hours AQ_AHEAD_HOURS
\getenv history_hours AQ_HISTORY_HOURS
\getenv history_batches AQ_HISTORY_BATCHES
\ir /queue-src/install-cron.sql
