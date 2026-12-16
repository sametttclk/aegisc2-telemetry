-- =============================================================================
-- AegisC2 Telemetry — PostgreSQL 16 + PostGIS 3.4 Schema & STANAG 4774 RLS DDL
-- Canonical Source: ARCHITECTURE.md Section 4.1
-- =============================================================================

CREATE EXTENSION IF NOT EXISTS postgis;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

-- -----------------------------------------------------------------------------
-- Non-superuser runtime application role (enforces FORCE ROW LEVEL SECURITY)
-- -----------------------------------------------------------------------------
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'aegisc2_app') THEN
        CREATE ROLE aegisc2_app LOGIN
            PASSWORD 'aegisc2_app_dev_2026'
            NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
    END IF;
END
$$;

-- -----------------------------------------------------------------------------
-- Canonical Enum Types
-- -----------------------------------------------------------------------------
CREATE TYPE platform_domain AS ENUM ('AIR', 'MARITIME');

CREATE TYPE classification_enum AS ENUM (
    'UNCLASSIFIED',
    'NATO_RESTRICTED',
    'NATO_CONFIDENTIAL',
    'NATO_SECRET'
);

CREATE TYPE zone_type_enum AS ENUM (
    'NO_FLY_ZONE',
    'MARITIME_EXCLUSION',
    'ADIZ',
    'RESTRICTED_OPERATIONS'
);

CREATE TYPE alert_type_enum AS ENUM (
    'GEOFENCE_ENTRY',
    'GEOFENCE_DWELL',
    'SPEED_ANOMALY',
    'ALTITUDE_ANOMALY',
    'SPOOFING_SUSPECTED'
);

CREATE TYPE alert_severity_enum AS ENUM ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL');

-- -----------------------------------------------------------------------------
-- 1. Track Positions (Range Partitioned by event_time daily)
-- -----------------------------------------------------------------------------
CREATE TABLE track_positions (
    id                    BIGSERIAL,
    track_id              VARCHAR(32)            NOT NULL,
    domain                platform_domain        NOT NULL,
    platform_identifier   VARCHAR(24)            NOT NULL,
    callsign              VARCHAR(32),
    position              GEOMETRY(PointZ, 4326) NOT NULL,
    speed_knots           DOUBLE PRECISION       NOT NULL CHECK (speed_knots >= 0),
    heading_deg           DOUBLE PRECISION       NOT NULL CHECK (heading_deg >= 0 AND heading_deg < 360),
    classification_level  classification_enum    NOT NULL,
    classification_rank   SMALLINT               NOT NULL CHECK (classification_rank BETWEEN 0 AND 3),
    releasable_to         TEXT[]                 NOT NULL DEFAULT ARRAY['PUBLIC'],
    stanag_envelope       JSONB                  NOT NULL,
    stanag_binding_hash   CHAR(64)               NOT NULL,
    event_time            TIMESTAMPTZ            NOT NULL,
    ingested_at           TIMESTAMPTZ            NOT NULL DEFAULT NOW(),
    PRIMARY KEY (id, event_time)
) PARTITION BY RANGE (event_time);

-- Default fallback partition so live telemetry never fails before daily partition creation
CREATE TABLE track_positions_default PARTITION OF track_positions DEFAULT;

-- Helper function to pre-create daily range partitions
CREATE OR REPLACE FUNCTION ensure_track_positions_partition(target_date DATE)
RETURNS VOID
LANGUAGE plpgsql
AS $$
DECLARE
    part_name TEXT := format('track_positions_%s', to_char(target_date, 'YYYY_MM_DD'));
    start_ts  TIMESTAMPTZ := target_date::TIMESTAMPTZ;
    end_ts    TIMESTAMPTZ := (target_date + 1)::TIMESTAMPTZ;
BEGIN
    EXECUTE format(
        'CREATE TABLE IF NOT EXISTS %I PARTITION OF track_positions FOR VALUES FROM (%L) TO (%L)',
        part_name, start_ts, end_ts
    );
END;
$$;

SELECT ensure_track_positions_partition(CURRENT_DATE);
SELECT ensure_track_positions_partition(CURRENT_DATE + 1);

CREATE INDEX idx_track_positions_geom ON track_positions USING GIST (position);
CREATE INDEX idx_track_positions_track_time ON track_positions (track_id, event_time DESC);
CREATE INDEX idx_track_positions_class_rank ON track_positions (classification_rank);
CREATE INDEX idx_track_positions_releasable ON track_positions USING GIN (releasable_to);

-- -----------------------------------------------------------------------------
-- 2. Restricted Airspaces & Maritime Exclusion Polygons
-- -----------------------------------------------------------------------------
CREATE TABLE restricted_airspaces (
    zone_id               UUID                   PRIMARY KEY DEFAULT uuid_generate_v4(),
    zone_code             VARCHAR(32)            NOT NULL UNIQUE,
    name                  VARCHAR(128)           NOT NULL,
    zone_type             zone_type_enum         NOT NULL,
    boundary              GEOMETRY(Polygon, 4326) NOT NULL,
    min_altitude_m        DOUBLE PRECISION       NOT NULL DEFAULT 0,
    max_altitude_m        DOUBLE PRECISION       NOT NULL DEFAULT 30000,
    classification_level  classification_enum    NOT NULL,
    classification_rank   SMALLINT               NOT NULL CHECK (classification_rank BETWEEN 0 AND 3),
    releasable_to         TEXT[]                 NOT NULL DEFAULT ARRAY['NATO'],
    active                BOOLEAN                NOT NULL DEFAULT TRUE,
    effective_from        TIMESTAMPTZ            NOT NULL DEFAULT NOW(),
    effective_to          TIMESTAMPTZ,
    created_by            VARCHAR(64)            NOT NULL,
    updated_at            TIMESTAMPTZ            NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_altitude_band CHECK (max_altitude_m >= min_altitude_m),
    CONSTRAINT chk_valid_polygon CHECK (ST_IsValid(boundary))
);

CREATE INDEX idx_restricted_airspaces_geom ON restricted_airspaces USING GIST (boundary);
CREATE INDEX idx_restricted_airspaces_active ON restricted_airspaces (active) WHERE active = TRUE;

-- -----------------------------------------------------------------------------
-- 3. Geofence & Kinematic Alerts
-- -----------------------------------------------------------------------------
CREATE TABLE geofence_alerts (
    alert_id              UUID                   PRIMARY KEY DEFAULT uuid_generate_v4(),
    track_id              VARCHAR(32)            NOT NULL,
    zone_id               UUID                   REFERENCES restricted_airspaces(zone_id),
    alert_type            alert_type_enum        NOT NULL,
    severity              alert_severity_enum    NOT NULL,
    violation_point       GEOMETRY(Point, 4326)  NOT NULL,
    classification_level  classification_enum    NOT NULL,
    classification_rank   SMALLINT               NOT NULL CHECK (classification_rank BETWEEN 0 AND 3),
    releasable_to         TEXT[]                 NOT NULL DEFAULT ARRAY['NATO'],
    details               JSONB                  NOT NULL DEFAULT '{}'::jsonb,
    acknowledged          BOOLEAN                NOT NULL DEFAULT FALSE,
    acknowledged_by       VARCHAR(64),
    acknowledged_at       TIMESTAMPTZ,
    detected_at           TIMESTAMPTZ            NOT NULL,
    latency_ms            INTEGER                NOT NULL CHECK (latency_ms >= 0)
);

CREATE INDEX idx_geofence_alerts_active ON geofence_alerts (acknowledged, detected_at DESC);
CREATE INDEX idx_geofence_alerts_geom ON geofence_alerts USING GIST (violation_point);

-- -----------------------------------------------------------------------------
-- 4. Immutable Security Audit Logs (Append-Only)
-- -----------------------------------------------------------------------------
CREATE TABLE security_audit_logs (
    audit_id                 BIGSERIAL           PRIMARY KEY,
    actor_id                 VARCHAR(64)         NOT NULL,
    actor_clearance          classification_enum NOT NULL,
    action                   VARCHAR(64)         NOT NULL,
    resource_type            VARCHAR(32)         NOT NULL,
    resource_id              VARCHAR(128),
    requested_classification classification_enum,
    decision                 VARCHAR(16)         NOT NULL CHECK (decision IN ('ALLOW', 'DENY')),
    source_ip                INET,
    correlation_id           UUID                NOT NULL,
    metadata                 JSONB               NOT NULL DEFAULT '{}'::jsonb,
    occurred_at              TIMESTAMPTZ         NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_audit_logs_occurred_at ON security_audit_logs (occurred_at DESC);
CREATE INDEX idx_audit_logs_actor ON security_audit_logs (actor_id, occurred_at DESC);

-- -----------------------------------------------------------------------------
-- 5. PostgreSQL Row-Level Security (RLS) Policies (Defense-in-Depth)
-- -----------------------------------------------------------------------------
ALTER TABLE track_positions ENABLE ROW LEVEL SECURITY;
ALTER TABLE track_positions FORCE ROW LEVEL SECURITY;

CREATE POLICY rls_track_positions_stanag ON track_positions
    FOR SELECT
    USING (
        classification_rank <= COALESCE(NULLIF(current_setting('app.current_clearance_rank', true), '')::SMALLINT, 0)
        AND (
            'PUBLIC' = ANY(releasable_to)
            OR releasable_to && string_to_array(
                COALESCE(current_setting('app.current_releasable_groups', true), 'PUBLIC'), ','
            )
        )
    );

CREATE POLICY rls_track_positions_insert ON track_positions
    FOR INSERT
    WITH CHECK (TRUE);

ALTER TABLE restricted_airspaces ENABLE ROW LEVEL SECURITY;
ALTER TABLE restricted_airspaces FORCE ROW LEVEL SECURITY;

CREATE POLICY rls_restricted_airspaces_stanag ON restricted_airspaces
    FOR SELECT
    USING (
        classification_rank <= COALESCE(NULLIF(current_setting('app.current_clearance_rank', true), '')::SMALLINT, 0)
    );

CREATE POLICY rls_restricted_airspaces_write ON restricted_airspaces
    FOR ALL
    USING (
        COALESCE(NULLIF(current_setting('app.current_clearance_rank', true), '')::SMALLINT, 0) >= 3
    )
    WITH CHECK (
        COALESCE(NULLIF(current_setting('app.current_clearance_rank', true), '')::SMALLINT, 0) >= 3
    );

ALTER TABLE geofence_alerts ENABLE ROW LEVEL SECURITY;
ALTER TABLE geofence_alerts FORCE ROW LEVEL SECURITY;

CREATE POLICY rls_geofence_alerts_stanag ON geofence_alerts
    FOR SELECT
    USING (
        classification_rank <= COALESCE(NULLIF(current_setting('app.current_clearance_rank', true), '')::SMALLINT, 0)
    );

CREATE POLICY rls_geofence_alerts_insert ON geofence_alerts
    FOR INSERT
    WITH CHECK (TRUE);

CREATE POLICY rls_geofence_alerts_ack ON geofence_alerts
    FOR UPDATE
    USING (
        classification_rank <= COALESCE(NULLIF(current_setting('app.current_clearance_rank', true), '')::SMALLINT, 0)
    )
    WITH CHECK (
        classification_rank <= COALESCE(NULLIF(current_setting('app.current_clearance_rank', true), '')::SMALLINT, 0)
    );

-- -----------------------------------------------------------------------------
-- 6. Least-Privilege Grants for Application Role (aegisc2_app)
--    security_audit_logs is strictly append-only (NO UPDATE / NO DELETE)
-- -----------------------------------------------------------------------------
GRANT USAGE ON SCHEMA public TO aegisc2_app;
GRANT SELECT, INSERT ON track_positions TO aegisc2_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON restricted_airspaces TO aegisc2_app;
GRANT SELECT, INSERT, UPDATE ON geofence_alerts TO aegisc2_app;
GRANT SELECT, INSERT ON security_audit_logs TO aegisc2_app;
REVOKE UPDATE, DELETE, TRUNCATE ON security_audit_logs FROM aegisc2_app, PUBLIC;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO aegisc2_app;
