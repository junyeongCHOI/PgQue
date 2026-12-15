-- A partial claim or ACK expands only the affected subscription.
BEGIN;
SET LOCAL search_path=pg_catalog,pg_temp;
CREATE SEQUENCE IF NOT EXISTS aq.consumer_pack_id AS bigint CACHE 64;
-- Share one immutable ID array across subscribers.
CREATE TABLE IF NOT EXISTS aq.shared_pack (
    pack_id bigint PRIMARY KEY,
    event_ids uuid[] NOT NULL CHECK (cardinality(event_ids) BETWEEN 1 AND 1000)
);
-- Full frame claims use this type to avoid per-event lookups.
ALTER TABLE aq.shared_pack ADD COLUMN IF NOT EXISTS frame_type text;
ALTER TABLE aq.shared_pack ALTER COLUMN event_ids SET STORAGE EXTERNAL;
REVOKE ALL ON aq.shared_pack FROM PUBLIC;

-- A live framed event stores an empty payload. Count open events, not subscriptions.
ALTER TABLE aq.shared_event ADD COLUMN IF NOT EXISTS frame_index smallint;
CREATE TABLE IF NOT EXISTS aq.shared_frame (
    frame_id bigint PRIMARY KEY,
    data bytea NOT NULL,
    remaining smallint NOT NULL CHECK (remaining BETWEEN 1 AND 64)
);
ALTER TABLE aq.shared_frame ALTER COLUMN data SET STORAGE EXTERNAL;
REVOKE ALL ON aq.shared_frame FROM PUBLIC;

-- A pre-frame client must not commit a claim and receive the placeholder.
CREATE OR REPLACE FUNCTION aq._wire_required() RETURNS bytea
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    RAISE EXCEPTION 'compressed frame requires a wire-capable queue reader' USING ERRCODE='0A000';
END
$$;
REVOKE ALL ON FUNCTION aq._wire_required() FROM PUBLIC;

CREATE TABLE IF NOT EXISTS aq.consumer_pack (
    pack_id bigint NOT NULL,
    group_id bigint NOT NULL,
    event_ids uuid[],
    scheduled boolean NOT NULL,
    visible_at timestamptz NOT NULL,
    expires_at timestamptz,
    state text NOT NULL DEFAULT 'ready' CHECK (state IN ('ready','inflight','acked','discarded')),
    ticket text COLLATE "C",
    worker text,
    ack_due_at timestamptz,
    PRIMARY KEY(pack_id,group_id),
    CHECK (cardinality(event_ids) BETWEEN 1 AND 1000),
    CHECK ((state='inflight')=(ack_due_at IS NOT NULL))
) WITH (fillfactor=80);
-- Pre-0.12 rows retain their inline IDs.
ALTER TABLE aq.consumer_pack ADD COLUMN IF NOT EXISTS item_count smallint;
DO $upgrade$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_constraint WHERE conrelid='aq.consumer_pack'::regclass
                  AND conname='consumer_pack_layout') THEN
        ALTER TABLE aq.consumer_pack ADD CONSTRAINT consumer_pack_layout
        CHECK (CASE WHEN item_count IS NULL THEN event_ids IS NOT NULL
                    ELSE event_ids IS NULL AND item_count BETWEEN 1 AND 1000 END) NOT VALID;
    END IF;
END
$upgrade$;
ALTER TABLE aq.consumer_pack ALTER COLUMN event_ids DROP NOT NULL;
CREATE INDEX IF NOT EXISTS consumer_pack_ready ON aq.consumer_pack(group_id,scheduled,visible_at)
    WHERE state='ready';
CREATE UNIQUE INDEX IF NOT EXISTS consumer_pack_receipt ON aq.consumer_pack(ticket) WHERE ticket IS NOT NULL;
CREATE INDEX IF NOT EXISTS consumer_pack_timeout ON aq.consumer_pack(ack_due_at) WHERE state='inflight';
CREATE INDEX IF NOT EXISTS consumer_pack_expiry ON aq.consumer_pack(expires_at)
    WHERE state='ready' AND expires_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS consumer_pack_closed ON aq.consumer_pack(pack_id)
    WHERE state IN ('acked','discarded');
REVOKE ALL ON aq.consumer_pack FROM PUBLIC;
REVOKE ALL ON SEQUENCE aq.consumer_pack_id FROM PUBLIC;

-- UUIDv8 receipts share a random claim prefix and use a 12-bit member index.
CREATE OR REPLACE FUNCTION aq._item_ticket(prefix text,i integer) RETURNS uuid
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT (prefix||pg_catalog.lpad(pg_catalog.to_hex(i),3,'0'))::uuid
$$;
CREATE OR REPLACE FUNCTION aq._expand_delivery(p_group bigint,p_pack bigint) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE b aq.consumer_pack%ROWTYPE;
BEGIN
    DELETE FROM aq.consumer_pack WHERE group_id=p_group AND pack_id=p_pack
        AND state IN ('ready','inflight','acked') RETURNING * INTO b;
    IF NOT FOUND THEN RETURN; END IF;
    IF b.event_ids IS NULL THEN
        SELECT s.event_ids INTO STRICT b.event_ids FROM aq.shared_pack s WHERE s.pack_id=p_pack;
        DELETE FROM aq.shared_pack s WHERE s.pack_id=p_pack
           AND NOT EXISTS (SELECT FROM aq.consumer_pack c WHERE c.pack_id=p_pack);
    END IF;
    INSERT INTO aq.consumer_delivery(event_id,group_id,scheduled,visible_at,expires_at,state,receipt,worker,ack_due_at,attempt)
    SELECT x.id,p_group,b.scheduled,b.visible_at,b.expires_at,b.state,
           aq._item_ticket(b.ticket,x.i::integer),b.worker,b.ack_due_at,
           CASE WHEN b.state IN ('inflight','acked') THEN 1 ELSE 0 END
    FROM unnest(b.event_ids) WITH ORDINALITY x(id,i);
END
$$;

-- Lock packs in ID order before resolving the individual receipts.
CREATE OR REPLACE FUNCTION aq._expand_tickets(p_group bigint,p_receipts uuid[]) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE k bigint;
BEGIN
    FOR k IN SELECT b.pack_id FROM aq.consumer_pack b WHERE b.group_id=p_group AND b.state IN ('inflight','acked')
        AND b.ticket IN (SELECT left(t::text,33) COLLATE "C" FROM unnest(p_receipts) t
                         WHERE get_byte(uuid_send(t),6)>>4=8)
        ORDER BY b.pack_id FOR UPDATE
    LOOP
        PERFORM aq._expand_delivery(p_group,k);
    END LOOP;
END
$$;

CREATE OR REPLACE FUNCTION aq._expand_overdue(p_group bigint,p_limit integer) RETURNS integer
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE r record; n integer:=0; cutoff timestamptz:=clock_timestamp();
BEGIN
    FOR r IN SELECT b.group_id,b.pack_id,coalesce(b.item_count,cardinality(b.event_ids)) AS items FROM aq.consumer_pack b
        WHERE b.state='inflight' AND b.ack_due_at<=cutoff AND (p_group IS NULL OR b.group_id=p_group)
        ORDER BY b.ack_due_at LIMIT p_limit FOR UPDATE SKIP LOCKED
    LOOP
        PERFORM aq._expand_delivery(r.group_id,r.pack_id);
        n:=n+r.items;
        EXIT WHEN n>=p_limit;
    END LOOP;
    RETURN n;
END
$$;
REVOKE ALL ON FUNCTION aq._item_ticket(text,integer),aq._expand_delivery(bigint,bigint),
    aq._expand_tickets(bigint,uuid[]),aq._expand_overdue(bigint,integer) FROM PUBLIC;
COMMIT;
