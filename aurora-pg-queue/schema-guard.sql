-- Definer routines rely on the queue owner controlling the aq namespace.
DO $check_owner$
DECLARE
    ns pg_catalog.pg_namespace%ROWTYPE;
BEGIN
    SET LOCAL search_path=pg_catalog,pg_temp;
    SELECT * INTO ns FROM pg_catalog.pg_namespace WHERE nspname='aq';
    IF ns.nspowner IS DISTINCT FROM current_user::regrole::oid
       OR EXISTS (SELECT FROM aclexplode(ns.nspacl) a
                   WHERE a.privilege_type='CREATE' AND a.grantee<>ns.nspowner)
       OR EXISTS (SELECT FROM pg_class c WHERE c.relnamespace=ns.oid AND c.relowner<>ns.nspowner)
       OR EXISTS (SELECT FROM pg_proc p WHERE p.pronamespace=ns.oid AND p.proowner<>ns.nspowner)
       OR EXISTS (SELECT FROM pg_type t WHERE t.typnamespace=ns.oid AND t.typowner<>ns.nspowner) THEN
        RAISE EXCEPTION 'The aq owner must own all queue objects and be the only role with CREATE on aq'
            USING ERRCODE='42501';
    END IF;
END
$check_owner$;
