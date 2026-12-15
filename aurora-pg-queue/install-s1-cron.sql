-- Fresh DB only. Register jobs on an existing current schema with cron-register.sql.
\set ON_ERROR_STOP on
\if :{?keep_hours}
\else
  \set keep_hours 1
\endif
\ir install-s1.sql
\ir cron-register.sql
