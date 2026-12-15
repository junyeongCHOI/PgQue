-- Install after once.sql. Each transaction acknowledges at most one event
-- and issues at most one new receipt. Use a short READ COMMITTED transaction.
BEGIN;

CREATE OR REPLACE FUNCTION aq.ack_and_consume_once(
    p_lane bigint,
    p_done_id uuid,
    p_receipt uuid,
    p_timeout interval DEFAULT interval '15 minutes'
) RETURNS TABLE(
    acknowledged boolean,
    event_id uuid,
    receipt uuid,
    payload text,
    expires_at timestamptz,
    ack_due_at timestamptz
) LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF p_lane IS NULL OR (p_done_id IS NULL) <> (p_receipt IS NULL) THEN
        RAISE EXCEPTION 'provide a lane and either both or neither of event ID and receipt'
            USING ERRCODE = '22023';
    END IF;

    acknowledged := false;
    IF p_done_id IS NOT NULL THEN
        -- Only the transition to success authorizes a new receive. The normal
        -- ack_once also returns true on retries and cannot signal this transition.
        UPDATE aq.once_job AS j SET acked_at = clock_timestamp(), payload = NULL
        WHERE j.event_id = p_done_id AND j.lane_id = p_lane AND j.receipt = p_receipt
          AND j.acked_at IS NULL AND j.failed_at IS NULL;
        IF NOT FOUND THEN
            acknowledged := EXISTS (
                SELECT FROM aq.once_job AS j
                WHERE j.event_id = p_done_id AND j.lane_id = p_lane
                  AND j.receipt = p_receipt AND j.acked_at IS NOT NULL
            );
            RETURN NEXT;
            RETURN;
        END IF;
        acknowledged := true;
    END IF;

    -- If this receive fails, the preceding ACK also rolls back. A committed
    -- but unseen receipt becomes a DLQ entry at its original deadline.
    SELECT c.event_id, c.receipt, c.payload, c.expires_at, c.ack_due_at
    INTO event_id, receipt, payload, expires_at, ack_due_at
    FROM aq.consume_once(p_lane, p_timeout, 1) AS c;
    RETURN NEXT;
END
$$;

REVOKE ALL ON FUNCTION aq.ack_and_consume_once(bigint, uuid, uuid, interval) FROM PUBLIC;
COMMIT;
