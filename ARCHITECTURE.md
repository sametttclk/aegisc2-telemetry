# ARCHITECTURE.md — AegisC2 Telemetry System Architecture

> **Document Version:** 1.0 (Phase 0 Baseline)  
> **System:** `aegisc2-telemetry`  
> **Standards Referenced:** C4 Model, NATO STANAG 4774 / 4778, RFC 7946 (GeoJSON), RFC 9457 (Problem Details), OGC Simple Features (PostGIS SRID 4326)

---

## 1. C4 Model Architectural Views

### 1.1 Level 1 — System Context Diagram (C1)

Illustrates the actors, external telemetry feeds, and high-level security boundaries interacting with the `aegisc2-telemetry` platform.

```mermaid
flowchart TB
    OBS["Civil / Unclassified Operator\n(Clearance: UNCLASSIFIED)\nMonitors civil air/sea traffic"]
    ANA["Intelligence Analyst\n(Clearance: NATO_CONFIDENTIAL)\nTriages alerts & restricted tracks"]
    CMD["C2 Tactical Commander\n(Clearance: NATO_SECRET)\nFull COP, geofence control & audit"]

    SIM["Telemetry Simulator\n(ADS-B & AIS Sensor Feeds)\nEmits tagged JSON/NMEA telemetry"]
    IDP["Identity Provider / JWT Issuer\n(Dev Auth Service / OIDC PKI)\nIssues STANAG clearance claims"]

    subgraph AEGIS["AegisC2 Telemetry Platform"]
        SYS["AegisC2 C2 & COP System\nReal-time stream ingestion, spatial geofencing,\nSTANAG 4774/4778 ABAC & Lakehouse archive"]
    end

    OBS -->|"HTTPS GeoJSON / WSS STOMP\n(UNCLASSIFIED view)"| SYS
    ANA -->|"HTTPS GeoJSON / WSS STOMP\n(Up to NATO_CONFIDENTIAL)"| SYS
    CMD -->|"HTTPS GeoJSON / WSS STOMP\n(Full NATO_SECRET + Admin)"| SYS

    SIM -->|"Kafka TCP\nADS-B & AIS Streams"| SYS
    SYS -->|"Validates JWT & Clearance Claims"| IDP
```

---

### 1.2 Level 2 — Container Diagram (C2)

Details the runtime containers orchestrated via Docker Compose, their protocols, and data ownership boundaries.

```mermaid
flowchart TB
    USER["C2 Operators & Commanders\n(Browser)"]

    subgraph FRONTEND["Presentation Tier"]
        COP["cop-frontend\nReact 18, TypeScript, Tailwind,\nshadcn/ui, Leaflet 2D, CesiumJS 3D\n(Port 3000)"]
    end

    subgraph INGEST["Ingestion & Streaming Tier"]
        SIM["telemetry-simulator\nPython 3.11+\nADS-B / AIS Generator"]
        KAFKA["Apache Kafka (KRaft)\nEvent Backbone\n(Ports 9092 / 29092)"]
        FLINK["stream-processor\nApache Flink (Java 21)\nCEP, Windowing & Geofencing\n(Port 8081)"]
    end

    subgraph CORE["Application & Security Tier"]
        C2["c2-core\nJava 21 (Virtual Threads)\nSpring Boot 3.x, Hexagonal\nJWT + ABAC + STOMP\n(Port 8080)"]
    end

    subgraph DATA["Operational Data & Lakehouse Tier"]
        PG[("PostgreSQL 16 + PostGIS 3.4\nTracks, Geofences, Alerts,\nAudit Logs + RLS\n(Port 5432)")]
        REDIS[("Redis 7\nLatest Track Positions &\nActive Alert Cache\n(Port 6379)")]
        SPARK["batch-analytics\nApache Spark\nDaily Compaction & Analytics\n(Port 8082)"]
        MINIO[("MinIO (S3)\nApache Iceberg / Parquet\nCold Archive\n(Ports 9000 / 9001)")]
    end

    USER -->|"HTTPS / WSS"| COP
    COP -->|"REST GeoJSON /api/v1\nSTOMP ws://.../ws/cop"| C2

    SIM -->|"Produce: telemetry.raw.*"| KAFKA
    KAFKA -->|"Consume: telemetry.raw.*"| FLINK
    FLINK -->|"Produce: telemetry.normalized\nalerts.geofence.violation\ndlq.telemetry.invalid"| KAFKA

    KAFKA -->|"Consume: normalized & alerts"| C2
    C2 -->|"Produce: control.geofence.updates"| KAFKA
    KAFKA -->|"Broadcast State Sync"| FLINK

    C2 -->|"JDBC + RLS Session Context"| PG
    C2 -->|"Lettuce / Redis GEO & Hash"| REDIS

    KAFKA -->|"Batch Read: telemetry.normalized"| SPARK
    PG -.->|"Historical Export / Metadata"| SPARK
    SPARK -->|"S3A Write: Iceberg / Parquet"| MINIO
```

---

### 1.3 Level 3 — `c2-core` Hexagonal Component Diagram (C3)

Enforces strict dependency inversion: all inbound and outbound adapters depend on `application` ports and pure `domain` models, while `domain` remains completely framework-agnostic.

```mermaid
flowchart LR
    subgraph IN_ADAPTERS["Inbound Adapters (Driving)"]
        REST["GeoJsonRestController\nGeofenceController\nAlertController\nAuditController\n(Spring MVC + OpenAPI)"]
        WS["CopStompController &\nStanagChannelInterceptor\n(Spring WebSocket STOMP)"]
        K_IN["TelemetryKafkaConsumer\nAlertKafkaConsumer\n(Spring Kafka)"]
        SEC["JwtAuthenticationFilter &\nStanagAbacMethodGuard\n(Spring Security)"]
    end

    subgraph APP["Application Core (Use Cases & Ports)"]
        P_IN["Inbound Ports\nTrackQueryUseCase\nGeofenceManagementUseCase\nAlertTriageUseCase\nAuditQueryUseCase"]
        SVC["Application Services\nTrackIngestionService\nSpatialQueryService\nGeofenceAdminService\nAlertDispatchService"]
        P_OUT["Outbound Ports\nTrackRepositoryPort\nGeofenceRepositoryPort\nHotTrackCachePort\nAlertStreamPublisherPort\nSecurityAuditPort"]
    end

    subgraph DOMAIN["Pure Domain Layer (Zero Framework Imports)"]
        D_MOD["Domain Entities & Value Objects\nTrackPosition, RestrictedAirspace,\nGeofenceAlert, StanagSecurityLabel,\nClassificationLevel, SecurityClearance"]
        D_POL["Domain Policies\nStanagDominancePolicy\nStanagBindingVerifier\nKinematicValidator"]
    end

    subgraph OUT_ADAPTERS["Outbound Adapters (Driven)"]
        PG_AD["PostGisTrackAdapter\nPostGisGeofenceAdapter\nRlsTransactionContextSetter\nAuditLogJdbcAdapter"]
        RD_AD["RedisHotTrackAdapter\n(Hash + GEO + ZSet)"]
        WS_OUT["StompBroadcastAdapter\n(Classification-Scoped Topics)"]
        K_OUT["GeofenceControlKafkaProducer\n(control.geofence.updates)"]
    end

    SEC --> REST
    SEC --> WS
    REST --> P_IN
    WS --> P_IN
    K_IN --> P_IN

    P_IN --> SVC
    SVC --> D_MOD
    SVC --> D_POL
    SVC --> P_OUT

    PG_AD -.->|"implements"| P_OUT
    RD_AD -.->|"implements"| P_OUT
    WS_OUT -.->|"implements"| P_OUT
    K_OUT -.->|"implements"| P_OUT
```

---

## 2. Data Flow & Streaming Topology

### 2.1 Apache Kafka (KRaft Mode) Topic Specification

All topics run with `min.insync.replicas=1` in local single-broker Docker Compose (configurable to `RF=3, min.insync.replicas=2` in production) and `lz4` compression for low CPU overhead.

| Topic Name | Partitions | Partition Key | Retention | Producer(s) | Consumer(s) | Purpose |
| :--- | :---: | :--- | :---: | :--- | :--- | :--- |
| `telemetry.raw.adsb` | `12` | `icao24` (6-char hex) | `24h` | `telemetry-simulator` | `stream-processor` | Raw airborne ADS-B JSON telemetry with STANAG 4774/4778 envelope. |
| `telemetry.raw.ais` | `12` | `mmsi` (9-digit numeric) | `24h` | `telemetry-simulator` | `stream-processor` | Raw maritime AIS NMEA 0183 / wrapped JSON packets with STANAG envelope. |
| `telemetry.normalized` | `12` | `track_id` (`ADSB:<icao24>` / `AIS:<mmsi>`) | `48h` | `stream-processor` | `c2-core`, `batch-analytics` | Validated, signature-verified, canonical WGS84 telemetry records. |
| `alerts.geofence.violation` | `6` | `track_id` | `7d` | `stream-processor` | `c2-core` | Real-time geofence incursion, dwell, and kinematic anomaly alarms. |
| `dlq.telemetry.invalid` | `6` | `source_id` (or `unknown`) | `30d` | `stream-processor` | Audit / Ops Tooling | Malformed NMEA/JSON, out-of-range WGS84 coords, or failed STANAG 4778 signatures. |
| `control.geofence.updates` | `1` (compacted) | `zone_id` (UUID) | Compacted | `c2-core` | `stream-processor` | Dynamic broadcast of restricted polygon creations, edits, and deactivations. |

**Partitioning Strategy:**
* Keying `telemetry.raw.adsb` by `icao24` and `telemetry.raw.ais` by `mmsi` ensures that all observations for a given aircraft or vessel land on the **exact same Kafka partition** and therefore the **exact same keyed Apache Flink subtask**.
* This guarantees strict per-platform chronological processing, accurate velocity/heading delta computation, and zero race conditions during geofence state transitions (`OUTSIDE -> INSIDE`).

### 2.2 Apache Flink Real-Time Processing Pipeline

```mermaid
flowchart LR
    SRC1["KafkaSource\ntelemetry.raw.adsb"] --> PARSE["Parse & Schema\nValidation Operator"]
    SRC2["KafkaSource\ntelemetry.raw.ais"] --> PARSE

    PARSE -->|"Valid Syntax"| VERIFY["STANAG 4778\nSHA-256 / HMAC\nBinding Verifier"]
    PARSE -->|"Side Output: Parse Error"| DLQ["KafkaSink\ndlq.telemetry.invalid"]

    VERIFY -->|"Signature Valid"| WM["Event-Time Watermark\nBoundedOutOfOrderness (5s)\nKeyBy(track_id)"]
    VERIFY -->|"Side Output: Tampered/Invalid"| DLQ

    WM --> NORM["KafkaSink\ntelemetry.normalized"]

    WM --> TUMB["Tumbling Window (10s)\nDownsample & Track Summary\n(COP Smoothing)"]
    WM --> SLID["Sliding Window (60s size / 10s slide)\nKinematic Anomaly Detector\n(Speed / Altitude Spoofing)"]

    CTRL["KafkaSource (Compacted)\ncontrol.geofence.updates"] -->|"BroadcastState\n(JTS STRtree Index)"| GEO["KeyedBroadcastProcessFunction\nReal-Time Geofence Evaluator\n(Entry / Dwell State Machine)"]
    WM --> GEO

    GEO -->|"Violation Detected (<500ms)"| ALERTS["KafkaSink\nalerts.geofence.violation"]
    SLID -->|"Anomaly Detected"| ALERTS
```

#### Windowing & State Mechanics
1. **Event-Time Watermarking:** Uses `WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(5))` extracted from the sensor `event_time` field, with `withIdleness(Duration.ofSeconds(15))` so quiet partitions never stall global watermarks.
2. **Tumbling Event-Time Window (10 seconds):** Aggregates high-frequency bursts (e.g., 10 Hz military transponders) into clean 10-second kinematic summaries (min/max/avg speed, latest heading, position delta) for downstream metrics and chart overlays while forwarding latest coordinates immediately for low-latency COP rendering.
3. **Sliding Event-Time Window (60-second size, 10-second slide):** Evaluates rolling trajectory physics per `track_id`:
   * **Maritime Speed Anomaly:** Flags vessels exceeding `50 knots` or instantaneous implied speed `> 80 knots` between consecutive points (GPS/AIS spoofing indicator).
   * **Airborne Altitude/Kinematic Anomaly:** Flags impossible vertical rates (`> 25,000 ft/min`) or teleportation jumps (`> 1,800 knots` ground speed).
4. **Broadcast State Spatial Geofencing:**
   * `restricted_airspaces` polygons are persisted in PostGIS as the system of record and published to compacted topic `control.geofence.updates`.
   * Flink ingests `control.geofence.updates` as a `BroadcastStream` and builds an in-memory JTS `STRtree` spatial index per TaskManager.
   * For every incoming verified `TrackPosition`, Flink performs O(log N) bounding-box pruning + exact polygon intersection + altitude band check (`min_altitude_m <= altitude_m <= max_altitude_m`) in under `5 ms` per record.
   * Per-track `MapState<UUID, ZonePresenceState>` prevents duplicate alert storms by emitting `GEOFENCE_ENTRY` on boundary crossing and `GEOFENCE_DWELL` only after sustained presence (configurable, default `60 s`).
   * End-to-end latency (`simulator emit -> Kafka -> Flink geofence alert -> c2-core -> STOMP`) is budgeted under **500 ms p99**.
5. **Checkpointing & Fault Tolerance:** Incremental RocksDB state backend with `EXACTLY_ONCE` checkpoints every `10,000 ms` persisted to MinIO (`s3a://aegisc2-lakehouse/flink-checkpoints`).
6. **DLQ Diagnostic Headers:** Every record sent to `dlq.telemetry.invalid` includes Kafka headers: `x-dlq-reason` (`MALFORMED_NMEA`, `SCHEMA_VIOLATION`, `COORDINATE_OUT_OF_RANGE`, `STANAG_SIGNATURE_INVALID`), `x-dlq-stage`, `x-original-topic`, and `x-failed-at`.

---

## 3. NATO STANAG 4774 / 4778 Security Labeling & ABAC Architecture

### 3.1 Classification Hierarchy & Dominance Rules

The platform models a strict lattice of confidentiality levels compliant with **NATO STANAG 4774**:

| Enum Value (`ClassificationLevel`) | Numeric Rank | NATO Marking | Releasability Example |
| :--- | :---: | :--- | :--- |
| `UNCLASSIFIED` | `0` | `NATO UNCLASSIFIED` | `["PUBLIC"]` or `["NATO"]` |
| `NATO_RESTRICTED` | `1` | `NATO RESTRICTED` | `["NATO"]` |
| `NATO_CONFIDENTIAL` | `2` | `NATO CONFIDENTIAL` | `["NATO", "TUR"]` |
| `NATO_SECRET` | `3` | `NATO SECRET` | `["NATO", "TUR", "EYES_ONLY"]` |

**Dominance Rule (Read Access):**  
A subject $S$ with `(clearance_rank, releasable_groups)` is authorized to read an object $O$ with `(classification_rank, releasable_to)` **if and only if**:
1. `S.clearance_rank >= O.classification_rank`, **AND**
2. `O.releasable_to` is empty/public **OR** `S.releasable_groups ∩ O.releasable_to != ∅`.

### 3.2 STANAG 4774 Metadata Label & STANAG 4778 Binding Envelope

Every telemetry message carries a STANAG 4774 confidentiality label cryptographically bound to the payload using STANAG 4778 binding semantics.

#### JSON Wire Representation (Kafka & Internal APIs)
```json
{
  "schemaVersion": "1.0",
  "bindingInformation": {
    "standard": "STANAG-4778",
    "bindingAlgorithm": "HMAC-SHA256",
    "dataDigestAlgorithm": "SHA-256",
    "dataDigest": "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    "metadataDigest": "8f434346648f6b96df89dda901c5176b10a6d83961dd3c1ac88b59b2dc327aa4",
    "signature": "b6d9f1a4c2e8307a91c5d4e2f7a0b3c6d9e1f2a3b4c5d6e7f8a9b0c1d2e3f4a5",
    "keyId": "aegis-hmac-key-2026-v1"
  },
  "confidentialityLabel": {
    "standard": "STANAG-4774",
    "policyIdentifier": "NATO",
    "classification": "NATO_SECRET",
    "categories": [
      {
        "tagName": "RELEASABLE_TO",
        "values": ["NATO", "TUR"]
      }
    ],
    "originatorId": "SENSOR-RADAR-AEGEAN-01",
    "creationDateTime": "2026-12-03T08:15:30.120Z",
    "reviewDateTime": "2036-12-03T08:15:30.120Z"
  },
  "payload": {
    "trackId": "ADSB:4BA9C2",
    "domain": "AIR",
    "platformIdentifier": "4BA9C2",
    "callsign": "TUAF104",
    "latitude": 38.4237,
    "longitude": 27.1428,
    "altitudeMeters": 9144.0,
    "speedKnots": 445.2,
    "headingDegrees": 268.5,
    "eventTime": "2026-12-03T08:15:30.100Z"
  }
}
```

#### STANAG 4774 XML Interoperability Profile (Export / Audit Envelope)
```xml
<s4774:OriginatorConfidentialityLabel xmlns:s4774="urn:nato:stanag:4774:confidentialitymetadatalabel:1:0">
  <s4774:ConfidentialityInformation>
    <s4774:PolicyIdentifier>NATO</s4774:PolicyIdentifier>
    <s4774:Classification>NATO_SECRET</s4774:Classification>
    <s4774:Category TagName="RELEASABLE_TO" Type="PERMISSIVE">
      <s4774:GenericValue>NATO</s4774:GenericValue>
      <s4774:GenericValue>TUR</s4774:GenericValue>
    </s4774:Category>
  </s4774:ConfidentialityInformation>
  <s4774:CreationDateTime>2026-12-03T08:15:30.120Z</s4774:CreationDateTime>
</s4774:OriginatorConfidentialityLabel>
```

### 3.3 Four-Layer Defense-in-Depth Enforcement

1. **Ingestion Layer (Apache Flink):** Recomputes `SHA-256(canonicalJson(payload))` and `SHA-256(canonicalJson(confidentialityLabel))` and validates `bindingInformation.signature`. Any mismatch (indicating label downgrade or payload spoofing) routes the message to `dlq.telemetry.invalid` and triggers a `STANAG_SIGNATURE_FAILURE` audit event.
2. **REST API Layer (Spring Security + ABAC):** `JwtAuthenticationFilter` parses signed JWT claims (`sub`, `clearance_level`, `clearance_rank`, `releasable_to`, `roles`). Method-level `@PreAuthorize` guards administrative mutations (e.g., geofence CRUD requires `ROLE_COMMANDER_SECRET`), while query services filter results via `StanagDominancePolicy`.
3. **Database Layer (PostgreSQL Row-Level Security):** Before executing any read against `track_positions`, `restricted_airspaces`, or `geofence_alerts`, `RlsTransactionContextSetter` executes `SET LOCAL app.current_clearance_rank = '<rank>'` and `SET LOCAL app.current_releasable_groups = '<csv>'` inside the active transaction. Even a bug in application SQL cannot leak higher-classification rows.
4. **WebSocket Layer (STOMP `ChannelInterceptor`):**
   * On `CONNECT`: validates Bearer JWT and binds the `StanagPrincipal` to the WebSocket session.
   * On `SUBSCRIBE`: inspects the destination topic (e.g., `/topic/tracks.secret`) and immediately rejects the subscription frame (`ACCESS_DENIED`) if the principal's clearance rank is below the channel's classification rank, writing an immutable `DENY` entry to `security_audit_logs`.
   * **Zero-Leakage Oracle Prevention:** Requesting a specific track by ID (e.g., `GET /api/v1/tracks/ADSB:4BA9C2/history`) whose classification exceeds the caller's clearance returns `404 Not Found` (identical to a nonexistent track) while silently recording `decision = 'DENY'` in `security_audit_logs`.

---

## 4. Database, Cache & Lakehouse Schemas

### 4.1 PostgreSQL 16 + PostGIS 3.4 DDL Draft

```sql
CREATE EXTENSION IF NOT EXISTS postgis;
CREATE EXTENSION IF NOT EXISTS "uuid-ossp";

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

-- 1. Track Positions (Range Partitioned by event_time daily)
CREATE TABLE track_positions (
    id                    BIGSERIAL,
    track_id              VARCHAR(32)         NOT NULL,  -- e.g. ADSB:4BA9C2 or AIS:271044812
    domain                platform_domain     NOT NULL,
    platform_identifier   VARCHAR(24)         NOT NULL,  -- ICAO24 or MMSI
    callsign              VARCHAR(32),
    position              GEOMETRY(PointZ, 4326) NOT NULL, -- (lon, lat, altitude_m)
    speed_knots           DOUBLE PRECISION    NOT NULL CHECK (speed_knots >= 0),
    heading_deg           DOUBLE PRECISION    NOT NULL CHECK (heading_deg >= 0 AND heading_deg < 360),
    classification_level  classification_enum NOT NULL,
    classification_rank   SMALLINT            NOT NULL CHECK (classification_rank BETWEEN 0 AND 3),
    releasable_to         TEXT[]              NOT NULL DEFAULT ARRAY['PUBLIC'],
    stanag_envelope       JSONB               NOT NULL,
    stanag_binding_hash   CHAR(64)            NOT NULL,
    event_time            TIMESTAMPTZ         NOT NULL,
    ingested_at           TIMESTAMPTZ         NOT NULL DEFAULT NOW(),
    PRIMARY KEY (id, event_time)
) PARTITION BY RANGE (event_time);

CREATE INDEX idx_track_positions_geom ON track_positions USING GIST (position);
CREATE INDEX idx_track_positions_track_time ON track_positions (track_id, event_time DESC);
CREATE INDEX idx_track_positions_class_rank ON track_positions (classification_rank);
CREATE INDEX idx_track_positions_releasable ON track_positions USING GIN (releasable_to);

-- 2. Restricted Airspaces & Maritime Exclusion Polygons
CREATE TABLE restricted_airspaces (
    zone_id               UUID                PRIMARY KEY DEFAULT uuid_generate_v4(),
    zone_code             VARCHAR(32)         NOT NULL UNIQUE,
    name                  VARCHAR(128)        NOT NULL,
    zone_type             zone_type_enum      NOT NULL,
    boundary              GEOMETRY(Polygon, 4326) NOT NULL,
    min_altitude_m        DOUBLE PRECISION    NOT NULL DEFAULT 0,
    max_altitude_m        DOUBLE PRECISION    NOT NULL DEFAULT 30000,
    classification_level  classification_enum NOT NULL,
    classification_rank   SMALLINT            NOT NULL CHECK (classification_rank BETWEEN 0 AND 3),
    releasable_to         TEXT[]              NOT NULL DEFAULT ARRAY['NATO'],
    active                BOOLEAN             NOT NULL DEFAULT TRUE,
    effective_from        TIMESTAMPTZ         NOT NULL DEFAULT NOW(),
    effective_to          TIMESTAMPTZ,
    created_by            VARCHAR(64)         NOT NULL,
    updated_at            TIMESTAMPTZ         NOT NULL DEFAULT NOW(),
    CONSTRAINT chk_altitude_band CHECK (max_altitude_m >= min_altitude_m),
    CONSTRAINT chk_valid_polygon CHECK (ST_IsValid(boundary))
);

CREATE INDEX idx_restricted_airspaces_geom ON restricted_airspaces USING GIST (boundary);
CREATE INDEX idx_restricted_airspaces_active ON restricted_airspaces (active) WHERE active = TRUE;

-- 3. Geofence & Kinematic Alerts
CREATE TABLE geofence_alerts (
    alert_id              UUID                PRIMARY KEY DEFAULT uuid_generate_v4(),
    track_id              VARCHAR(32)         NOT NULL,
    zone_id               UUID                REFERENCES restricted_airspaces(zone_id),
    alert_type            alert_type_enum     NOT NULL,
    severity              alert_severity_enum NOT NULL,
    violation_point       GEOMETRY(Point, 4326) NOT NULL,
    classification_level  classification_enum NOT NULL,
    classification_rank   SMALLINT            NOT NULL CHECK (classification_rank BETWEEN 0 AND 3),
    releasable_to         TEXT[]              NOT NULL DEFAULT ARRAY['NATO'],
    details               JSONB               NOT NULL DEFAULT '{}'::jsonb,
    acknowledged          BOOLEAN             NOT NULL DEFAULT FALSE,
    acknowledged_by       VARCHAR(64),
    acknowledged_at       TIMESTAMPTZ,
    detected_at           TIMESTAMPTZ         NOT NULL,
    latency_ms            INTEGER             NOT NULL CHECK (latency_ms >= 0)
);

CREATE INDEX idx_geofence_alerts_active ON geofence_alerts (acknowledged, detected_at DESC);
CREATE INDEX idx_geofence_alerts_geom ON geofence_alerts USING GIST (violation_point);

-- 4. Immutable Security Audit Logs (Append-Only)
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
-- Application DB role only receives INSERT and SELECT on security_audit_logs (NO UPDATE / DELETE).

-- 5. PostgreSQL Row-Level Security (RLS) Policies (Defense-in-Depth)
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

ALTER TABLE restricted_airspaces ENABLE ROW LEVEL SECURITY;
ALTER TABLE restricted_airspaces FORCE ROW LEVEL SECURITY;

CREATE POLICY rls_restricted_airspaces_stanag ON restricted_airspaces
    FOR SELECT
    USING (
        classification_rank <= COALESCE(NULLIF(current_setting('app.current_clearance_rank', true), '')::SMALLINT, 0)
    );

ALTER TABLE geofence_alerts ENABLE ROW LEVEL SECURITY;
ALTER TABLE geofence_alerts FORCE ROW LEVEL SECURITY;

CREATE POLICY rls_geofence_alerts_stanag ON geofence_alerts
    FOR SELECT
    USING (
        classification_rank <= COALESCE(NULLIF(current_setting('app.current_clearance_rank', true), '')::SMALLINT, 0)
    );
```

### 4.2 Redis 7 Hot State Key Design

| Key Pattern | Redis Type | TTL | Description |
| :--- | :--- | :---: | :--- |
| `track:latest:{track_id}` | `HASH` | `300s` | Latest telemetry snapshot including `lon`, `lat`, `alt`, `speed`, `heading`, `classification_rank`, `releasable_to`. |
| `track:geo:{domain}:{classification}` | `GEO` | Sliding | Classification-segregated geospatial index enabling fast bounding-box lookups without cross-level contamination. |
| `alerts:active:{classification}` | `ZSET` | `86400s` | Active unacknowledged `alert_id` entries scored by epoch milliseconds. |

### 4.3 MinIO (S3) Lakehouse & Apache Parquet / Iceberg Partitioning

Apache Spark (`services/batch-analytics`) runs scheduled micro-batch / hourly archival jobs consuming `telemetry.normalized` and compacting data into an **Apache Iceberg** catalog backed by Zstd-compressed **Apache Parquet** files on MinIO (`bucket: aegisc2-lakehouse`).

```text
s3a://aegisc2-lakehouse/
├── flink-checkpoints/                          # Flink incremental RocksDB state snapshots
└── warehouse/
    └── aegisc2/
        ├── telemetry_archive/                  # Iceberg Table: aegisc2.telemetry_archive
        │   ├── metadata/                       # Iceberg v2 manifests & snapshots
        │   └── data/
        │       └── domain=AIR/
        │           └── classification=UNCLASSIFIED/
        │               └── event_date=2026-12-03/
        │                   └── hour=08/
        │                       └── part-00000-<uuid>.zstd.parquet
        │       └── domain=MARITIME/
        │           └── classification=NATO_SECRET/
        │               └── event_date=2026-12-03/
        │                   └── hour=08/
        │                       └── part-00000-<uuid>.zstd.parquet
        └── daily_mission_kpis/                 # Aggregated daily track counts, incursion heatmaps
```

**Why Partition by `(domain, classification, event_date, hour)`?**
1. **Security Isolation:** MinIO/S3 IAM prefix policies can physically restrict analytical Spark readers to `classification=UNCLASSIFIED/*` directories.
2. **Query Pruning:** Post-mission historical replay queries filter by date/hour and domain, skipping > 95% of cold storage files.
3. **Small-File Prevention:** Spark compacts streaming records into target `128 MB` Parquet row groups per partition.

---

## 5. REST & WebSocket API Contracts

### 5.1 REST Endpoints (`/api/v1`)

All endpoints (except `POST /api/v1/auth/token` and `/actuator/health`) require `Authorization: Bearer <JWT>`. OpenAPI 3.1 documentation is published at `/v3/api-docs` and `/swagger-ui.html`.

| Method | Path | Required Role / Clearance | Content-Type | Description |
| :--- | :--- | :--- | :--- | :--- |
| `POST` | `/api/v1/auth/token` | Public (Dev Auth) | `application/json` | Authenticates demo credentials and returns signed JWT with STANAG clearance claims. |
| `GET` | `/api/v1/tracks` | Any authenticated | `application/geo+json` | Returns latest tracks within `bbox=minLon,minLat,maxLon,maxLat`, filtered by `domain`, `since`, and caller STANAG clearance. |
| `GET` | `/api/v1/tracks/{trackId}/history` | Any authenticated | `application/geo+json` | Returns GeoJSON `FeatureCollection` (`LineString` + timestamped `Point` features) for `[from, to]`. Returns `404` if hidden by clearance. |
| `GET` | `/api/v1/geofences` | Any authenticated | `application/geo+json` | Lists active restricted polygons visible at caller's clearance level. |
| `POST` | `/api/v1/geofences` | `ROLE_COMMANDER_SECRET` | `application/geo+json` | Creates a restricted polygon in PostGIS and publishes to `control.geofence.updates`. |
| `PUT` | `/api/v1/geofences/{zoneId}` | `ROLE_COMMANDER_SECRET` | `application/geo+json` | Updates polygon geometry/altitude/status and broadcasts update to Flink. |
| `DELETE` | `/api/v1/geofences/{zoneId}` | `ROLE_COMMANDER_SECRET` | `application/json` | Soft-deactivates a restricted zone and broadcasts removal to Flink. |
| `GET` | `/api/v1/alerts` | Any authenticated | `application/json` | Paginated list of geofence and anomaly alerts (`activeOnly`, `severity`, `page`, `size`) filtered by RLS. |
| `POST` | `/api/v1/alerts/{alertId}/acknowledge` | `ROLE_ANALYST_CONFIDENTIAL`+ | `application/json` | Marks an alert acknowledged (only if caller clearance >= alert classification). |
| `GET` | `/api/v1/audit-logs` | `ROLE_COMMANDER_SECRET` | `application/json` | Queries immutable `security_audit_logs` by `actorId`, `decision`, `from`, `to`. |

#### Example Response: `GET /api/v1/tracks?bbox=25.0,36.0,30.0,41.0&domain=AIR`
```json
{
  "type": "FeatureCollection",
  "metadata": {
    "generatedAt": "2026-12-03T08:15:31.020Z",
    "appliedClearance": "NATO_CONFIDENTIAL",
    "count": 1
  },
  "features": [
    {
      "type": "Feature",
      "id": "ADSB:4BA110",
      "geometry": {
        "type": "Point",
        "coordinates": [27.1428, 38.4237, 8534.4]
      },
      "properties": {
        "trackId": "ADSB:4BA110",
        "domain": "AIR",
        "platformIdentifier": "4BA110",
        "callsign": "THY421",
        "speedKnots": 430.5,
        "headingDegrees": 265.0,
        "classification": "UNCLASSIFIED",
        "releasableTo": ["PUBLIC"],
        "eventTime": "2026-12-03T08:15:30.900Z"
      }
    }
  ]
}
```

### 5.2 Live COP WebSocket / STOMP Channels

* **Endpoint:** `ws://localhost:8080/ws/cop` (native WebSocket with SockJS fallback).
* **Authentication:** Client supplies `Authorization: Bearer <JWT>` in STOMP `CONNECT` headers.
* **Classification-Segregated Topics:** To guarantee zero cross-classification fan-out leakage, `c2-core` publishes updates strictly to the topic matching each object's exact `ClassificationLevel`. A `NATO_SECRET` client subscribes to all four tiers; an `UNCLASSIFIED` client is permitted to subscribe **only** to `*.unclassified`.

| STOMP Destination | Minimum Required Clearance | Payload Format |
| :--- | :--- | :--- |
| `/topic/tracks.unclassified` | `UNCLASSIFIED` | GeoJSON `Feature` (single track position update) |
| `/topic/tracks.restricted` | `NATO_RESTRICTED` | GeoJSON `Feature` |
| `/topic/tracks.confidential` | `NATO_CONFIDENTIAL` | GeoJSON `Feature` |
| `/topic/tracks.secret` | `NATO_SECRET` | GeoJSON `Feature` |
| `/topic/alerts.unclassified` | `UNCLASSIFIED` | `GeofenceAlertEvent` JSON |
| `/topic/alerts.restricted` | `NATO_RESTRICTED` | `GeofenceAlertEvent` JSON |
| `/topic/alerts.confidential` | `NATO_CONFIDENTIAL` | `GeofenceAlertEvent` JSON |
| `/topic/alerts.secret` | `NATO_SECRET` | `GeofenceAlertEvent` JSON |
| `/user/queue/errors` | Any authenticated | RFC 9457 error notification for rejected frames |

#### Example STOMP Alert Payload (`/topic/alerts.confidential`)
```json
{
  "alertId": "9c3d417e-4b2a-4910-b12e-6d92a01b771a",
  "trackId": "AIS:271044812",
  "zoneId": "f47ac10b-58cc-4372-a567-0e02b2c3d479",
  "zoneCode": "MEZ-AEGEAN-04",
  "alertType": "GEOFENCE_ENTRY",
  "severity": "CRITICAL",
  "classification": "NATO_CONFIDENTIAL",
  "violationPoint": {
    "type": "Point",
    "coordinates": [26.8214, 38.5102]
  },
  "detectedAt": "2026-12-03T08:16:02.310Z",
  "latencyMs": 142
}
```

### 5.3 Standard Error Response Format (RFC 9457 Problem Details)

All `4xx` and `5xx` REST responses use `Content-Type: application/problem+json` with deterministic error codes and a traceable `correlationId`:

```json
{
  "type": "https://aegisc2.local/errors/insufficient-clearance",
  "title": "Insufficient Security Clearance",
  "status": 403,
  "detail": "Role ROLE_COMMANDER_SECRET is required to modify restricted airspace polygons.",
  "instance": "/api/v1/geofences",
  "errorCode": "AEGIS_SEC_403",
  "correlationId": "c1f8a214-8e23-4c9a-9a41-3e21b0f90d11",
  "timestamp": "2026-12-03T08:20:11.402Z"
}
```

| HTTP Status | `errorCode` | Trigger Condition |
| :---: | :--- | :--- |
| `400` | `AEGIS_VAL_400` | Invalid bounding box, self-intersecting GeoJSON polygon, or malformed request body. |
| `401` | `AEGIS_AUTH_401` | Missing, expired, or invalid JWT signature. |
| `403` | `AEGIS_SEC_403` | Caller lacks required role/clearance for administrative action or STOMP channel. |
| `404` | `AEGIS_RES_404` | Resource does not exist **or** is masked from caller by STANAG clearance rules. |
| `409` | `AEGIS_CON_409` | Duplicate `zone_code` or optimistic lock conflict on alert acknowledgment. |
| `503` | `AEGIS_SYS_503` | Downstream PostGIS, Redis, or Kafka broker temporarily unavailable. |
