-- Does not drop the queue, extension, logs, procedures, or another owner's jobs.
\ir cron-context.sql
\connect -reuse-previous=on postgres
BEGIN;
SET LOCAL search_path=pg_catalog,pg_temp;
SELECT pg_catalog.pg_advisory_xact_lock(170525,901);
SELECT jobname,cron.unschedule(jobid) AS removed FROM cron.job
WHERE username=current_user AND current_user=:'aq_owner'
  AND ((database=:'aq_db' AND jobname IN (:'aq_prefix'||'groups',:'aq_prefix'||'maintenance'))
       OR (database='postgres' AND jobname=:'aq_prefix'||'logs'))
  AND starts_with(command,'/* aq-cron '||:'aq_prefix'||' */ ');
COMMIT;
