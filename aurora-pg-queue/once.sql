-- Dedicated at-most-once dispatch. Install after reserve.sql under the same owner.
-- A producer supplies one stable UUID for each logical action across all lanes.
-- A worker starts work only after it has confirmed the receive transaction committed.
BEGIN;

CREATE TABLE IF NOT EXISTS aq.once_job (
    event_id uuid PRIMARY KEY,
    lane_id bigint NOT NULL REFERENCES aq.lane,
    payload text,
    payload_hash bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    expires_at timestamptz,
    issued_at timestamptz,
    receipt uuid,
    ack_due_at timestamptz,
    acked_at timestamptz,
    failed_at timestamptz,
    error_text text,
    CHECK ((receipt IS NULL) = (issued_at IS NULL)),
    CHECK ((receipt IS NULL) = (ack_due_at IS NULL)),
    CHECK (receipt IS NOT NULL OR (acked_at IS NULL AND failed_at IS NULL)),
    CHECK (acked_at IS NULL OR failed_at IS NULL),
    hourly boolean NOT NULL DEFAULT false,
    trimmed boolean NOT NULL DEFAULT false,
    CONSTRAINT once_body_location CHECK ((payload IS NULL) = (hourly OR trimmed OR acked_at IS NOT NULL))
);

-- Upgrade the original inline-only layout without rewriting existing messages.
ALTER TABLE aq.once_job ADD COLUMN IF NOT EXISTS hourly boolean NOT NULL DEFAULT false,
                        ADD COLUMN IF NOT EXISTS trimmed boolean NOT NULL DEFAULT false;
DO $$
DECLARE old_check name;
BEGIN
    IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid='aq.once_job'::regclass AND conname='once_body_location') THEN
        SELECT conname INTO STRICT old_check FROM pg_constraint
        WHERE conrelid='aq.once_job'::regclass AND contype='c'
        AND pg_get_constraintdef(oid) LIKE '%(payload IS NULL) = (acked_at IS NOT NULL)%';
        EXECUTE format('ALTER TABLE aq.once_job DROP CONSTRAINT %I',old_check);
        ALTER TABLE aq.once_job ADD CONSTRAINT once_body_location
            CHECK ((payload IS NULL) = (hourly OR trimmed OR acked_at IS NOT NULL)) NOT VALID;
    END IF;
END
$$;
CREATE INDEX IF NOT EXISTS once_inline_due ON aq.once_job(expires_at)
    WHERE NOT hourly AND NOT trimmed AND receipt IS NULL AND expires_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS once_preserve ON aq.once_job (expires_at)
    WHERE hourly AND receipt IS NOT NULL AND acked_at IS NULL;

-- Earliest expiry first, then creation time. Expired jobs stay available to
-- operators without adding an ever-growing expired prefix to the worker scan.
ALTER TABLE aq.once_job ADD COLUMN IF NOT EXISTS hibernated boolean NOT NULL DEFAULT false;
CREATE INDEX IF NOT EXISTS once_job_sleeping ON aq.once_job(lane_id) WHERE hibernated;
CREATE INDEX IF NOT EXISTS once_ready ON aq.once_job
    (lane_id, coalesce(expires_at, 'infinity'::timestamptz), created_at, event_id)
    WHERE receipt IS NULL AND NOT hibernated;
CREATE INDEX IF NOT EXISTS once_timeout ON aq.once_job (ack_due_at, lane_id)
    WHERE receipt IS NOT NULL AND acked_at IS NULL AND failed_at IS NULL;
CREATE INDEX IF NOT EXISTS once_expiry ON aq.once_job (expires_at, lane_id)
    WHERE receipt IS NULL AND expires_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS once_failure ON aq.once_job (failed_at, lane_id) WHERE failed_at IS NOT NULL;

-- The durable row itself is the dead letter. There is no interval between
-- two queues, scheduled sweep, or opportunity for an expired receipt to retry.
-- Never expose the worker's ACK capability in the operator view.
CREATE OR REPLACE VIEW aq.once_dlq AS
    SELECT j.lane_id, j.event_id, coalesce(j.payload,d.payload) AS payload, j.created_at, j.expires_at, j.issued_at,
           j.ack_due_at, j.error_text, j.ack_due_at AS dead_at, 'ack_timeout'::text AS reason
    FROM aq.once_job AS j
    LEFT JOIN aq.ttl_payload AS d ON j.hourly AND d.expires_at=j.expires_at AND d.id=j.event_id AND NOT d.is_block
    WHERE j.receipt IS NOT NULL AND j.acked_at IS NULL AND j.failed_at IS NULL
      AND j.ack_due_at <= statement_timestamp()
    UNION ALL
    SELECT j.lane_id, j.event_id, coalesce(j.payload,d.payload) AS payload, j.created_at, j.expires_at, j.issued_at,
           j.ack_due_at, j.error_text, j.failed_at, 'failed'
    FROM aq.once_job AS j
    LEFT JOIN aq.ttl_payload AS d ON j.hourly AND d.expires_at=j.expires_at AND d.id=j.event_id AND NOT d.is_block
    WHERE j.failed_at IS NOT NULL
    UNION ALL
    SELECT j.lane_id,j.event_id,j.payload,j.created_at,j.expires_at,j.issued_at,
           j.ack_due_at,j.error_text,j.expires_at,'expired'
    FROM aq.once_job j
    WHERE NOT j.hourly AND NOT j.trimmed AND j.receipt IS NULL AND j.expires_at <= statement_timestamp()
    UNION ALL
    SELECT j.lane_id,j.event_id,d.payload,j.created_at,j.expires_at,j.issued_at,
           j.ack_due_at,j.error_text,j.expires_at,'expired'
    FROM aq.once_job j
    JOIN aq.ttl_payload d ON d.expires_at=j.expires_at AND d.id=j.event_id AND NOT d.is_block
    WHERE j.hourly AND j.receipt IS NULL AND j.expires_at <= statement_timestamp()
      AND j.expires_at >= (SELECT min(h.starts_at) FROM aq.ttl_hour h);

-- Resolve placement and ingress in one executor call, once per request,
-- independent of item count. The lock fences STOPPED/DRAINING.
CREATE OR REPLACE FUNCTION aq._publish_flags(p_lane bigint,p_expiry timestamptz)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET plan_cache_mode=force_generic_plan AS $$
DECLARE cold boolean; accepting boolean; timed boolean;
BEGIN
    SELECT CASE WHEN l.hibernate THEN aq._still_cold(l.quota_keys) ELSE false END,l.accepting,EXISTS(SELECT FROM aq.ttl_hour h WHERE h.starts_at=date_trunc('hour',p_expiry,'UTC'))
    INTO cold,accepting,timed FROM aq.lane l WHERE l.lane_id=p_lane FOR KEY SHARE OF l;
    IF NOT accepting THEN
        RAISE EXCEPTION 'lane % is closed to publishing',p_lane USING ERRCODE='55000';
    END IF;
    -- Low bit selects hourly storage, second bit skips the ready index.
    RETURN coalesce(timed::integer,0) + 2*coalesce(cold::integer,0);
END
$$;
REVOKE ALL ON FUNCTION aq._publish_flags(bigint,timestamptz) FROM PUBLIC;

CREATE OR REPLACE FUNCTION aq.enqueue_once(
    p_lane bigint, p_event_id uuid, p_payload text, p_ttl interval DEFAULT NULL
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    expiry timestamptz := aq._deadline(statement_timestamp(),p_ttl);
    flags integer := aq._publish_flags(p_lane,expiry);
    timed boolean := (flags & 1)=1;
    cold boolean := (flags & 2)=2;
    fingerprint bytea := sha256(convert_to(p_payload, 'UTF8'));
BEGIN
    IF p_lane IS NULL OR p_event_id IS NULL OR p_payload IS NULL THEN
        RAISE EXCEPTION 'lane, event ID and payload required' USING ERRCODE = '22023';
    END IF;
    INSERT INTO aq.once_job (hibernated,event_id, lane_id, payload, payload_hash, expires_at, hourly)
    VALUES (cold,p_event_id,p_lane,CASE WHEN NOT timed THEN p_payload END,fingerprint,expiry,timed)
    ON CONFLICT (event_id) DO NOTHING;
    IF FOUND THEN
        IF timed THEN
            INSERT INTO aq.ttl_payload(expires_at,id,is_block,payload) VALUES (expiry,p_event_id,false,p_payload);
        END IF;
        RETURN true;
    END IF;

    -- A new command sees the winner of a concurrent insert at READ COMMITTED.
    -- A matching replay never changes the original TTL or any dispatch state.
    IF NOT EXISTS (
        SELECT FROM aq.once_job AS j
        WHERE j.event_id = p_event_id AND j.lane_id = p_lane AND j.payload_hash = fingerprint
    ) THEN
        RAISE EXCEPTION 'event ID reused with a different lane or payload' USING ERRCODE = '22023';
    END IF;
    RETURN false;
END
$$;

CREATE OR REPLACE FUNCTION aq._missing_body() RETURNS text
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'missing hourly queue payload, dispatch rolled back' USING ERRCODE='40001';
END
$$;
REVOKE ALL ON FUNCTION aq._missing_body() FROM PUBLIC;

CREATE OR REPLACE FUNCTION aq.consume_once(
    p_lane bigint, p_timeout interval DEFAULT interval '15 minutes', p_limit integer DEFAULT 1
) RETURNS TABLE(event_id uuid, receipt uuid, payload text, expires_at timestamptz, ack_due_at timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    t timestamptz := clock_timestamp();
    candidate tid;
    expiry timestamptz;
    positions tid[];
    expirations timestamptz[];
    issued_count integer;
    quota_keys text[];
    allowed boolean;
    grant_count integer;
    deadline timestamptz;
BEGIN
    IF p_lane IS NULL OR p_timeout IS NULL OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'lane, positive timeout and limit of 1..10000 required' USING ERRCODE = '22023';
    END IF;
    PERFORM aq._deadline(t, p_timeout);

    IF p_limit = 1 THEN
        SELECT j.ctid, j.expires_at INTO candidate, expiry FROM ONLY aq.once_job AS j
        WHERE NOT j.hibernated AND j.lane_id = p_lane AND j.receipt IS NULL
          AND coalesce(j.expires_at, 'infinity'::timestamptz) > t
        ORDER BY coalesce(j.expires_at, 'infinity'::timestamptz), j.created_at, j.event_id
        LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
        IF NOT FOUND THEN RETURN; END IF;

        SELECT r.allowed, r.admitted_at INTO allowed, t FROM aq._reserve_one(p_lane, expiry) AS r;
        IF FOUND THEN
            IF NOT allowed THEN RETURN; END IF;
        ELSE
            SELECT l.quota_keys INTO STRICT quota_keys FROM aq.lane AS l WHERE l.lane_id = p_lane FOR KEY SHARE OF l;
            PERFORM aq.lock_quota_keys(quota_keys);
            t := clock_timestamp();
            IF expiry <= t THEN RETURN; END IF;
            IF cardinality(quota_keys) > 0 THEN
                SELECT q.granted INTO STRICT grant_count FROM aq._take_locked_quota_at(quota_keys, 1, t) AS q;
                IF grant_count = 0 THEN RETURN; END IF;
            END IF;
        END IF;
        deadline := aq._deadline(t, p_timeout);
        RETURN QUERY
        UPDATE ONLY aq.once_job AS j SET receipt = gen_random_uuid(), issued_at = t, ack_due_at = deadline
        WHERE j.ctid = candidate AND j.receipt IS NULL
        RETURNING j.event_id, j.receipt,
          CASE WHEN j.hourly THEN coalesce((SELECT d.payload FROM aq.ttl_payload AS d
              WHERE d.expires_at=j.expires_at AND d.id=j.event_id AND NOT d.is_block),aq._missing_body())
          ELSE j.payload END, j.expires_at, j.ack_due_at;
        RETURN;
    END IF;

    -- Each item receives a separate receipt. Debit the common dimensions once
    -- for the admitted subset. A concurrent single worker owns its own reserves.
    -- Hold all candidates until commit. Their physical addresses remain
    -- stable under these row locks, so neither the TTL check nor the UPDATE
    -- needs to join the input IDs back to a growing receipt history.
    SELECT array_agg(c.pos ORDER BY c.expires_at, c.created_at, c.event_id),
           array_agg(c.expires_at ORDER BY c.expires_at, c.created_at, c.event_id)
    INTO positions, expirations
    FROM (
        SELECT j.ctid AS pos, j.event_id, j.expires_at, j.created_at FROM ONLY aq.once_job AS j
        WHERE NOT j.hibernated AND j.lane_id = p_lane AND j.receipt IS NULL
          AND coalesce(j.expires_at, 'infinity'::timestamptz) > t
        ORDER BY coalesce(j.expires_at, 'infinity'::timestamptz), j.created_at, j.event_id
        LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    ) AS c;
    IF positions IS NULL THEN RETURN; END IF;
    SELECT l.quota_keys INTO STRICT quota_keys FROM aq.lane AS l WHERE l.lane_id = p_lane FOR KEY SHARE OF l;
    PERFORM aq.lock_quota_keys(quota_keys);
    t := clock_timestamp();
    -- Recheck time after waiting for shared quota rows. TTLs are sorted
    -- earliest first, NULLs last, so only an expired prefix can be skipped.
    IF expirations[1] <= t THEN
        SELECT array_agg(u.pos ORDER BY u.ord) INTO positions
        FROM unnest(positions, expirations) WITH ORDINALITY AS u(pos, expiry, ord)
        WHERE u.expiry IS NULL OR u.expiry > t;
        IF positions IS NULL THEN RETURN; END IF;
    END IF;

    SELECT q.granted INTO STRICT grant_count
    FROM aq._take_locked_quota_at(quota_keys, cardinality(positions), t) AS q;
    IF grant_count = 0 THEN RETURN; END IF;
    deadline := aq._deadline(t, p_timeout);
    RETURN QUERY
    UPDATE ONLY aq.once_job AS j SET receipt = gen_random_uuid(), issued_at = t, ack_due_at = deadline
    WHERE j.ctid = ANY(positions[1:grant_count])
    RETURNING j.event_id, j.receipt,
          CASE WHEN j.hourly THEN coalesce((SELECT d.payload FROM aq.ttl_payload AS d
              WHERE d.expires_at=j.expires_at AND d.id=j.event_id AND NOT d.is_block),aq._missing_body())
          ELSE j.payload END, j.expires_at, j.ack_due_at;
    GET DIAGNOSTICS issued_count = ROW_COUNT;
    IF issued_count <> grant_count THEN
        RAISE EXCEPTION 'lost a locked dispatch row' USING ERRCODE = '40001';
    END IF;
END
$$;

-- Terminal outcomes are mutually exclusive. A late ACK resolves an unconfirmed
-- dispatch. Its receipt remains available for retries after a lost ACK response.
CREATE OR REPLACE FUNCTION aq.ack_once(p_event_id uuid, p_receipt uuid)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    UPDATE aq.once_job AS j SET acked_at = clock_timestamp(), payload = NULL
    WHERE j.event_id = p_event_id AND j.receipt = p_receipt
      AND j.failed_at IS NULL AND j.acked_at IS NULL;
    IF FOUND THEN RETURN true; END IF;
    RETURN EXISTS (SELECT FROM aq.once_job AS j WHERE j.event_id = p_event_id
                   AND j.receipt = p_receipt AND j.acked_at IS NOT NULL);
END
$$;

CREATE OR REPLACE FUNCTION aq.fail_once(p_event_id uuid, p_receipt uuid, p_error text)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF p_error IS NULL OR btrim(p_error) = '' THEN
        RAISE EXCEPTION 'failure description required' USING ERRCODE = '22023';
    END IF;
    UPDATE aq.once_job AS j SET failed_at = clock_timestamp(), error_text = p_error
    WHERE j.event_id = p_event_id AND j.receipt = p_receipt
      AND j.failed_at IS NULL AND j.acked_at IS NULL;
    IF FOUND THEN RETURN true; END IF;
    RETURN EXISTS (SELECT FROM aq.once_job AS j WHERE j.event_id = p_event_id
                   AND j.receipt = p_receipt AND j.failed_at IS NOT NULL AND j.error_text = p_error);
END
$$;

REVOKE ALL ON TABLE aq.once_job, aq.once_dlq FROM PUBLIC;
REVOKE ALL ON FUNCTION aq.enqueue_once(bigint,uuid,text,interval),
    aq.consume_once(bigint,interval,integer), aq.ack_once(uuid,uuid),
    aq.fail_once(uuid,uuid,text) FROM PUBLIC;
COMMIT;
