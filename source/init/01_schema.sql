-- Source system: a small claims application (OLTP). This is the database we capture
-- changes from - nothing here knows about Kafka or the lakehouse.

CREATE SCHEMA claims_app;

CREATE TABLE claims_app.members (
    member_id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    first_name        TEXT        NOT NULL,
    last_name         TEXT        NOT NULL,
    date_of_birth     DATE        NOT NULL,
    line_of_business  TEXT        NOT NULL CHECK (line_of_business IN ('COMMERCIAL', 'MEDICARE', 'MEDICAID')),
    address_line      TEXT,
    city              TEXT,
    state             CHAR(2),
    zip_code          TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE claims_app.providers (
    provider_id  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    npi          TEXT        NOT NULL UNIQUE,
    name         TEXT        NOT NULL,
    specialty    TEXT        NOT NULL,
    state        CHAR(2)     NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- A claim moves SUBMITTED -> ADJUDICATED -> PAID | DENIED. Submitted claims can be voided
-- (deleted). version goes up on every update, so downstream can check ordering.
CREATE TABLE claims_app.claims (
    claim_id         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    member_id        BIGINT        NOT NULL REFERENCES claims_app.members (member_id),
    provider_id      BIGINT        NOT NULL REFERENCES claims_app.providers (provider_id),
    service_date     DATE          NOT NULL,
    diagnosis_code   TEXT          NOT NULL,
    procedure_code   TEXT          NOT NULL,
    billed_amount    NUMERIC(12,2) NOT NULL CHECK (billed_amount >= 0),
    allowed_amount   NUMERIC(12,2),
    paid_amount      NUMERIC(12,2),
    status           TEXT          NOT NULL DEFAULT 'SUBMITTED'
                     CHECK (status IN ('SUBMITTED', 'ADJUDICATED', 'PAID', 'DENIED')),
    version          INTEGER       NOT NULL DEFAULT 1,
    created_at       TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at       TIMESTAMPTZ   NOT NULL DEFAULT now()
);

CREATE INDEX claims_status_idx ON claims_app.claims (status);
CREATE INDEX claims_member_idx ON claims_app.claims (member_id);

-- updated_at (and version on claims) maintained by the database, not by whoever writes
CREATE FUNCTION claims_app.touch() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.updated_at := now();
    IF TG_TABLE_NAME = 'claims' THEN
        NEW.version := OLD.version + 1;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER members_touch   BEFORE UPDATE ON claims_app.members   FOR EACH ROW EXECUTE FUNCTION claims_app.touch();
CREATE TRIGGER providers_touch BEFORE UPDATE ON claims_app.providers FOR EACH ROW EXECUTE FUNCTION claims_app.touch();
CREATE TRIGGER claims_touch    BEFORE UPDATE ON claims_app.claims    FOR EACH ROW EXECUTE FUNCTION claims_app.touch();

-- ------------------------------------------------------------------ CDC setup
-- FULL replica identity: updates and deletes carry the whole old row, not just the key.
-- Costs some WAL; worth it so a delete event still says which member the claim was for.
ALTER TABLE claims_app.members   REPLICA IDENTITY FULL;
ALTER TABLE claims_app.providers REPLICA IDENTITY FULL;
ALTER TABLE claims_app.claims    REPLICA IDENTITY FULL;

-- Debezium reads only what's in this publication (pgoutput plugin).
CREATE PUBLICATION cdc_publication FOR TABLE claims_app.members, claims_app.providers, claims_app.claims;

-- Debezium connects as its own role: replication + read, no write.
-- Local docker password only; a real deployment takes it from a secret store.
CREATE ROLE debezium WITH LOGIN REPLICATION PASSWORD 'debezium';
GRANT USAGE ON SCHEMA claims_app TO debezium;
GRANT SELECT ON ALL TABLES IN SCHEMA claims_app TO debezium;
