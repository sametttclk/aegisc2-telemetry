-- =============================================================================
-- AegisC2 Telemetry — Demo Restricted Airspaces & Operator Profiles Seed
-- Canonical Source: README.md Section 3 & V_MODEL_TEST_PLAN.md (TC-03, TC-05)
-- =============================================================================

-- Demo operator profile reference table (for local JWT dev auth & documentation)
CREATE TABLE IF NOT EXISTS demo_operator_profiles (
    username              VARCHAR(64)         PRIMARY KEY,
    clearance_level       classification_enum NOT NULL,
    clearance_rank        SMALLINT            NOT NULL CHECK (clearance_rank BETWEEN 0 AND 3),
    spring_role           VARCHAR(64)         NOT NULL,
    releasable_groups     TEXT[]              NOT NULL,
    description           TEXT                NOT NULL
);

INSERT INTO demo_operator_profiles
    (username, clearance_level, clearance_rank, spring_role, releasable_groups, description)
VALUES
    ('observer_unclass', 'UNCLASSIFIED',      0, 'ROLE_OPERATOR_UNCLASSIFIED', ARRAY['PUBLIC'],              'Civil/Unclassified operator monitoring civil ADS-B/AIS tracks'),
    ('analyst_conf',     'NATO_CONFIDENTIAL', 2, 'ROLE_ANALYST_CONFIDENTIAL',  ARRAY['PUBLIC','NATO','TUR'], 'Intelligence analyst triaging tracks and alerts up to NATO_CONFIDENTIAL'),
    ('commander_secret', 'NATO_SECRET',       3, 'ROLE_COMMANDER_SECRET',      ARRAY['PUBLIC','NATO','TUR'], 'C2 tactical commander with full NATO_SECRET COP, geofence admin & audit')
ON CONFLICT (username) DO NOTHING;

GRANT SELECT ON demo_operator_profiles TO aegisc2_app;

-- Seed initial Aegean Sea restricted polygons matching ARCHITECTURE.md & V_MODEL_TEST_PLAN.md
SET LOCAL app.current_clearance_rank = '3';
SET LOCAL app.current_releasable_groups = 'PUBLIC,NATO,TUR';

INSERT INTO restricted_airspaces (
    zone_id,
    zone_code,
    name,
    zone_type,
    boundary,
    min_altitude_m,
    max_altitude_m,
    classification_level,
    classification_rank,
    releasable_to,
    active,
    created_by
)
VALUES
    (
        'f47ac10b-58cc-4372-a567-0e02b2c3d479',
        'MEZ-AEGEAN-04',
        'Aegean Maritime Exclusion Zone 04',
        'MARITIME_EXCLUSION',
        ST_GeomFromText('POLYGON((26.60 38.30, 27.05 38.30, 27.05 38.70, 26.60 38.70, 26.60 38.30))', 4326),
        0,
        500,
        'NATO_CONFIDENTIAL',
        2,
        ARRAY['NATO', 'TUR'],
        TRUE,
        'commander_secret'
    ),
    (
        'a1b2c3d4-1111-4222-8333-444455556666',
        'NFZ-AEGEAN-01',
        'Northern Aegean Tactical No-Fly Zone 01',
        'NO_FLY_ZONE',
        ST_GeomFromText('POLYGON((25.50 39.10, 26.30 39.10, 26.30 39.80, 25.50 39.80, 25.50 39.10))', 4326),
        0,
        18000,
        'NATO_SECRET',
        3,
        ARRAY['NATO', 'TUR'],
        TRUE,
        'commander_secret'
    ),
    (
        'b2c3d4e5-2222-4333-8444-555566667777',
        'ADIZ-PUBLIC-01',
        'Civil Aviation Identification Sector 01',
        'ADIZ',
        ST_GeomFromText('POLYGON((27.20 37.50, 28.20 37.50, 28.20 38.20, 27.20 38.20, 27.20 37.50))', 4326),
        0,
        15000,
        'UNCLASSIFIED',
        0,
        ARRAY['PUBLIC'],
        TRUE,
        'commander_secret'
    )
ON CONFLICT (zone_code) DO NOTHING;
