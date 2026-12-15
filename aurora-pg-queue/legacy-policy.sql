-- Legacy UUIDs were retained indefinitely through 0.11. Fresh installations
-- enable timed retirement. An upgrade preserves the previous setting until
-- the owner explicitly opts in. No rows on a producer or consumer path.
BEGIN;
CREATE TABLE IF NOT EXISTS aq.legacy_retention (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    enabled boolean NOT NULL
);
REVOKE ALL ON aq.legacy_retention FROM PUBLIC;
CREATE OR REPLACE PROCEDURE aq.maintain_legacy_history(p_history integer,p_keep integer)
LANGUAGE plpgsql AS $$
BEGIN
    IF p_history>0 AND EXISTS (SELECT FROM aq.legacy_retention WHERE enabled) THEN
        CALL aq.run_legacy_cleanup(p_history,p_keep);
    END IF;
END
$$;
REVOKE ALL ON PROCEDURE aq.maintain_legacy_history(integer,integer) FROM PUBLIC;
COMMIT;
