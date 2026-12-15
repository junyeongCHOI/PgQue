-- Consumer groups use a separate delivery ledger.
BEGIN;
SET LOCAL search_path=pg_catalog,pg_temp;
CREATE TABLE IF NOT EXISTS aq.consumer_group (
    group_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    lane_id bigint NOT NULL REFERENCES aq.lane,
    group_name text COLLATE "C" NOT NULL,
    filters text[] COLLATE "C" NOT NULL,
    ack_timeout interval NOT NULL,
    max_retries integer NOT NULL CHECK (max_retries BETWEEN 0 AND 100),
    retry_delay interval NOT NULL,
    retry_max interval NOT NULL,
    required boolean NOT NULL,
    paused boolean NOT NULL DEFAULT false,
    capacity bigint,
    window_seconds integer NOT NULL,
    UNIQUE(lane_id,group_name)
);
-- An uncapped claim locks policy without writing a counter.
CREATE TABLE IF NOT EXISTS aq.consumer_budget (
    group_id bigint PRIMARY KEY REFERENCES aq.consumer_group,
    window_start timestamptz,
    used bigint NOT NULL DEFAULT 0,
    hold_until timestamptz
) WITH (fillfactor=60);

-- Retain the UUID and signature after the final delivery closes.
CREATE TABLE IF NOT EXISTS aq.shared_event (
    event_id uuid PRIMARY KEY,
    lane_id bigint NOT NULL,
    event_type text COLLATE "C" NOT NULL,
    pack_id bigint,
    created_at timestamptz NOT NULL,
    scheduled_at timestamptz,
    expires_at timestamptz,
    payload bytea,
    signature bytea NOT NULL,
    closed_at timestamptz,
    CHECK ((payload IS NULL)=(closed_at IS NOT NULL))
);
ALTER TABLE aq.shared_event ALTER COLUMN payload SET STORAGE EXTERNAL;
CREATE INDEX IF NOT EXISTS shared_closed ON aq.shared_event(closed_at) WHERE closed_at IS NOT NULL;

-- Keep event_id first for the last-subscriber lookup.
CREATE TABLE IF NOT EXISTS aq.consumer_delivery (
    event_id uuid NOT NULL,
    group_id bigint NOT NULL,
    scheduled boolean NOT NULL,
    visible_at timestamptz NOT NULL,
    expires_at timestamptz,
    receipt uuid,
    ack_due_at timestamptz,
    attempt integer NOT NULL DEFAULT 0,
    state text NOT NULL DEFAULT 'ready',
    worker text,
    reason text,
    failed_at timestamptz,
    PRIMARY KEY(event_id,group_id),
    CHECK (state IN ('ready','inflight','acked','dead','discarded')),
    CHECK ((state='inflight')=(ack_due_at IS NOT NULL)),
    CHECK (state<>'inflight' OR receipt IS NOT NULL)
) WITH (fillfactor=78);
CREATE INDEX IF NOT EXISTS delivery_ready ON aq.consumer_delivery(group_id,scheduled,visible_at)
    WHERE state='ready';
CREATE UNIQUE INDEX IF NOT EXISTS delivery_ticket ON aq.consumer_delivery(receipt)
    WHERE receipt IS NOT NULL;
CREATE INDEX IF NOT EXISTS delivery_due ON aq.consumer_delivery(ack_due_at)
    WHERE state='inflight';
CREATE INDEX IF NOT EXISTS delivery_expiry ON aq.consumer_delivery(expires_at)
    WHERE state='ready' AND expires_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS delivery_failures ON aq.consumer_delivery(group_id,failed_at,event_id)
    WHERE state='dead';
CREATE INDEX IF NOT EXISTS delivery_finished ON aq.consumer_delivery(event_id)
    WHERE state IN ('acked','discarded');
REVOKE ALL ON aq.consumer_group,aq.consumer_budget,aq.shared_event,aq.consumer_delivery FROM PUBLIC;

CREATE OR REPLACE FUNCTION aq._consumer_filters(p_filters text[]) RETURNS text[]
LANGUAGE plpgsql IMMUTABLE SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_filters IS NULL OR array_ndims(p_filters)>1 OR cardinality(p_filters)>256 OR
       EXISTS (SELECT FROM unnest(p_filters) f WHERE f IS NULL OR octet_length(f)>128
         OR (f<>'*' AND f COLLATE "C" !~ '^[a-zA-Z0-9_-]+([.][a-zA-Z0-9_-]+)*([.][*])?$')) THEN
        RAISE EXCEPTION 'invalid event filter list' USING ERRCODE='22023';
    END IF;
    IF '*'=ANY(p_filters) THEN RETURN ARRAY['*']; END IF;
    RETURN ARRAY(SELECT DISTINCT f COLLATE "C" FROM unnest(p_filters) f ORDER BY 1);
END
$$;

CREATE OR REPLACE FUNCTION aq.create_consumer_group(
    p_lane bigint,p_name text,p_filters text[] DEFAULT ARRAY['*'],
    p_ack_timeout interval DEFAULT '15 minutes',p_max_retries integer DEFAULT 0,
    p_retry_delay interval DEFAULT '1 second',p_retry_max interval DEFAULT '5 minutes',
    p_required boolean DEFAULT false,p_capacity bigint DEFAULT NULL,p_window interval DEFAULT '1 second'
) RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    secs integer:=aq._group_seconds(p_window,p_capacity);
    patterns text[]:=aq._consumer_filters(p_filters);
    g aq.consumer_group%ROWTYPE;
    id bigint;
BEGIN
    IF p_name IS NULL OR octet_length(p_name) NOT BETWEEN 1 AND 128 OR
       p_name COLLATE "C" ~ '^[[:space:]]|[[:space:]]$|[[:cntrl:]]' OR
       p_max_retries IS NULL OR p_max_retries NOT BETWEEN 0 AND 100 OR p_required IS NULL OR
       p_ack_timeout IS NULL OR p_ack_timeout<=interval '0' OR p_ack_timeout>interval '7 days' OR
       p_retry_delay IS NULL OR p_retry_delay<interval '0' OR
       p_retry_max IS NULL OR p_retry_max<p_retry_delay OR p_retry_max>interval '7 days' OR
       EXISTS (SELECT FROM unnest(ARRAY[p_ack_timeout,p_retry_delay,p_retry_max]) v
          WHERE NOT isfinite(v) OR extract(year FROM v)<>0 OR extract(month FROM v)<>0) THEN
        RAISE EXCEPTION 'invalid consumer group, timeout or retry policy' USING ERRCODE='22023';
    END IF;
    PERFORM FROM aq.lane WHERE lane_id=p_lane FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'unknown lane' USING ERRCODE='23503'; END IF;
    SELECT * INTO g FROM aq.consumer_group WHERE lane_id=p_lane AND group_name=p_name;
    IF FOUND THEN
        IF (g.filters,g.ack_timeout,g.max_retries,g.retry_delay,g.retry_max,g.required,g.capacity,g.window_seconds)
           IS DISTINCT FROM (patterns,p_ack_timeout,p_max_retries,p_retry_delay,p_retry_max,p_required,p_capacity,secs) THEN
            RAISE EXCEPTION 'consumer group already has another policy' USING ERRCODE='22023';
        END IF;
        RETURN g.group_id;
    END IF;
    INSERT INTO aq.consumer_group(lane_id,group_name,filters,ack_timeout,max_retries,retry_delay,
        retry_max,required,capacity,window_seconds) VALUES(p_lane,p_name,patterns,p_ack_timeout,
        p_max_retries,p_retry_delay,p_retry_max,p_required,p_capacity,secs) RETURNING group_id INTO id;
    INSERT INTO aq.consumer_budget(group_id) VALUES(id);
    RETURN id;
END
$$;

CREATE OR REPLACE FUNCTION aq.set_consumer_filters(p_lane bigint,p_name text,p_filters text[])
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    -- Serialize with publishing. A replay never creates additional recipients.
    PERFORM FROM aq.lane WHERE lane_id=p_lane FOR UPDATE;
    UPDATE aq.consumer_group SET filters=aq._consumer_filters(p_filters)
    WHERE lane_id=p_lane AND group_name=p_name;
    IF NOT FOUND THEN RAISE EXCEPTION 'unknown consumer group' USING ERRCODE='22023'; END IF;
END
$$;
CREATE OR REPLACE FUNCTION aq.set_consumer_rate(p_lane bigint,p_name text,p_capacity bigint,
    p_window interval DEFAULT '1 second') RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE g aq.consumer_group%ROWTYPE; secs integer:=aq._group_seconds(p_window,p_capacity);
    width interval:=make_interval(secs=>secs); t timestamptz;
BEGIN
    SELECT * INTO STRICT g FROM aq.consumer_group WHERE lane_id=p_lane AND group_name=p_name FOR UPDATE;
    IF g.capacity IS NOT DISTINCT FROM p_capacity AND g.window_seconds=secs THEN RETURN; END IF;
    t:=clock_timestamp();
    IF g.window_seconds<>secs THEN
        -- Changing the window defers new permits. A cap-only edit preserves spend.
        UPDATE aq.consumer_budget SET hold_until=CASE WHEN window_start IS NOT NULL OR hold_until>t
            THEN greatest(hold_until,date_bin(width,t,'epoch'::timestamptz)+width) END,
            window_start=NULL,used=0 WHERE group_id=g.group_id;
    END IF;
    UPDATE aq.consumer_group SET capacity=p_capacity,window_seconds=secs WHERE group_id=g.group_id;
END
$$;
CREATE OR REPLACE FUNCTION aq.pause_consumer_group(p_lane bigint,p_name text) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    UPDATE aq.consumer_group SET paused=true WHERE lane_id=p_lane AND group_name=p_name;
    IF NOT FOUND THEN RAISE EXCEPTION 'unknown consumer group' USING ERRCODE='22023'; END IF;
END
$$;
CREATE OR REPLACE FUNCTION aq.resume_consumer_group(p_lane bigint,p_name text) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    UPDATE aq.consumer_group SET paused=false WHERE lane_id=p_lane AND group_name=p_name;
    IF NOT FOUND THEN RAISE EXCEPTION 'unknown consumer group' USING ERRCODE='22023'; END IF;
END
$$;
REVOKE ALL ON FUNCTION aq._consumer_filters(text[]),
    aq.create_consumer_group(bigint,text,text[],interval,integer,interval,interval,boolean,bigint,interval),
    aq.set_consumer_filters(bigint,text,text[]),aq.set_consumer_rate(bigint,text,bigint,interval),
    aq.pause_consumer_group(bigint,text),aq.resume_consumer_group(bigint,text) FROM PUBLIC;
COMMIT;
