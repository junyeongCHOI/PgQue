-- Internal. Start in the queue database, using its installer login.
\set ON_ERROR_STOP on
\set AUTOCOMMIT on
DO $check$
BEGIN
    IF pg_catalog.pg_is_in_recovery() OR current_setting('transaction_read_only')::boolean THEN
        RAISE EXCEPTION 'Connect to the writer';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_namespace WHERE nspname='aq' AND nspowner=current_user::regrole)
       OR current_user<>session_user THEN
        RAISE EXCEPTION 'Log in directly as the aq schema owner in the queue database';
    END IF;
END
$check$;
SELECT current_database() AS aq_db, oid AS aq_oid, current_user AS aq_owner,
       'aq_'||oid||'_' AS aq_prefix FROM pg_catalog.pg_database WHERE datname=current_database() \gset
