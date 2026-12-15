-- One bounded maintenance pass independent of the TTL retention schedule.
-- Run via psql in autocommit mode, or invoke the CALL directly on the writer.
\set ON_ERROR_STOP on
\set AUTOCOMMIT on
SET lock_timeout='1s';
CALL aq.run_group_maintenance(256,64,3);
RESET lock_timeout;
