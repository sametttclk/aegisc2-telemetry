# V_MODEL_TEST_PLAN.md — AegisC2 Telemetry V-Model Verification & Validation Plan

> **Document Version:** 1.0 (Phase 0 Baseline)  
> **System:** `aegisc2-telemetry`  
> **Verification Standard:** Defense Systems Engineering V-Model (IEEE 1012 / ISO/IEC/IEEE 29119 inspired)  
> **Test Tooling:** JUnit 5, Mockito, Testcontainers (Apache Kafka KRaft + PostGIS 3.4 + Redis 7), Flink MiniCluster, Pytest, JaCoCo (`>= 80%` line coverage gate)

---

## 1. V-Model Verification Lifecycle

In defense Command & Control (C2) engineering, every specification artifact on the left leg of the V-Model maps directly to an automated verification level on the right leg. No requirement is considered complete until its mapped test cases pass in CI.

```mermaid
flowchart TB
    subgraph LEFT["Specification & Design (Left Leg)"]
        L1["System Requirements\nSYS-REQ-01 .. SYS-REQ-10"]
        L2["System & Container Architecture\nARCHITECTURE.md (C1 / C2)"]
        L3["Component & Interface Design\nHexagonal Ports, PostGIS DDL, APIs (C3)"]
        L4["Module Implementation\nPhase 1 - Phase 4 Code"]
    end

    subgraph RIGHT["Verification & Validation (Right Leg)"]
        R1["System & Performance Testing\nEnd-to-End COP, Spark Lakehouse, Load SLA"]
        R2["Integration Testing\nTestcontainers (Kafka + PostGIS + Redis) & Flink"]
        R3["Unit Testing\nJUnit 5, Mockito, Domain & Policy Isolation"]
    end

    L1 --> L2 --> L3 --> L4
    L4 --> R3 --> R2 --> R1

    L1 -.->|"Validated by RTM"| R1
    L2 -.->|"Verified by Contracts"| R2
    L3 -.->|"Verified by Pure Domain Tests"| R3
```

---

## 2. System Requirements Specification (`SYS-REQ-01` .. `SYS-REQ-10`)

### 2.1 Functional Requirements (FR)

| Req ID | Category | Priority | Requirement Statement | Target Metric / Acceptance Criterion |
| :--- | :---: | :---: | :--- | :--- |
| **`SYS-REQ-01`** | Functional | P0 | **Multi-Domain Real-Time Ingestion:** The system shall ingest simulated airborne (ADS-B, keyed by `icao24`) and maritime (AIS NMEA/JSON, keyed by `mmsi`) telemetry concurrently via Apache Kafka (KRaft mode) while preserving strict per-platform message ordering. | 100% per-`track_id` chronological order preserved across 12 Kafka partitions on `telemetry.raw.adsb` and `telemetry.raw.ais`. |
| **`SYS-REQ-02`** | Functional | P0 | **Validation, STANAG 4778 Verification & DLQ Routing:** The stream processor shall validate payload syntax, WGS84 coordinate bounds, and STANAG 4778 cryptographic binding signatures, deterministically routing invalid or tampered records to `dlq.telemetry.invalid` with diagnostic headers without halting stream processing. | 100% of malformed NMEA/JSON and invalid-signature messages routed to `dlq.telemetry.invalid` with `x-dlq-reason` header; zero consumer crashes. |
| **`SYS-REQ-03`** | Functional | P0 | **Real-Time Spatial Geofence Alerting:** Apache Flink shall evaluate live airborne and maritime track positions against active PostGIS-backed `restricted_airspaces` polygons (including 3D altitude bands) and publish incursion alerts to `alerts.geofence.violation`. | End-to-end geofence alert generation latency `< 500 ms` (p99) from telemetry ingestion to alert emission; zero duplicate entry alerts while dwelling. |
| **`SYS-REQ-04`** | Functional | P1 | **Kinematic Anomaly Detection:** Apache Flink shall detect velocity and altitude anomalies (e.g., maritime vessel speed `> 50 knots`, airborne jump `> 1,800 knots`) over a 60-second sliding window (10-second slide) and emit `SPEED_ANOMALY` / `SPOOFING_SUSPECTED` alerts. | 100% detection of injected spoofing trajectories in automated window harness tests; zero false positives on nominal flight/vessel paths. |
| **`SYS-REQ-05`** | Functional | P0 | **STANAG 4774 / 4778 Multi-Level Security (ABAC + RLS):** The system shall restrict visibility of tracks, geofences, and alerts strictly according to caller JWT clearance (`UNCLASSIFIED`, `NATO_RESTRICTED`, `NATO_CONFIDENTIAL`, `NATO_SECRET`) and `releasable_to` categories across REST, STOMP WebSocket, and PostgreSQL RLS. | 0% leakage of higher-classification records across REST GeoJSON queries, direct track-ID lookups (`404` masking), STOMP subscriptions (`ACCESS_DENIED`), and raw SQL queries under RLS. |
| **`SYS-REQ-06`** | Functional | P1 | **Live 2D/3D COP Streaming & GeoJSON API:** `c2-core` shall expose OGC-compliant GeoJSON REST endpoints (`bbox` spatial queries, track history, geofence CRUD) and classification-segregated STOMP/WebSocket channels consumed by the React/Leaflet/CesiumJS COP interface. | Valid RFC 7946 `FeatureCollection` responses; live track updates rendered in COP within `< 500 ms` of normalization; dynamic geofence edits propagated to Flink within `< 2 s`. |
| **`SYS-REQ-07`** | Functional | P1 | **Lakehouse Batch Archival & Cold Analytics:** Apache Spark shall periodically archive normalized telemetry into Apache Iceberg / Parquet datasets on MinIO partitioned by `(domain, classification, event_date, hour)` without altering operational PostGIS latency. | 100% record reconciliation between archived `telemetry.normalized` window and Parquet row counts in MinIO; partitions strictly segregated by `classification`. |

### 2.2 Non-Functional Requirements (NFR)

| Req ID | Category | Priority | Requirement Statement | Target Metric / Acceptance Criterion |
| :--- | :---: | :---: | :--- | :--- |
| **`SYS-REQ-08`** | NFR — Performance | P0 | **High-Throughput Streaming & Virtual Thread Concurrency:** The pipeline shall sustain high-frequency multi-domain telemetry bursts and concurrent COP clients using Java 21 Virtual Threads without carrier-thread pinning or unbounded memory growth. | Sustained throughput `>= 5,000 events/sec` across Kafka + Flink + `c2-core`; p99 geofence alert latency `< 500 ms`; p95 REST `GET /api/v1/tracks` response `< 150 ms` under 200 concurrent clients. |
| **`SYS-REQ-09`** | NFR — Security & Audit | P0 | **Immutable Security Auditability:** Every authentication event, access denial (REST or STOMP), geofence mutation, and STANAG 4778 signature failure shall be persisted to append-only `security_audit_logs` with `correlation_id`. | 100% of `DENY` and admin mutation actions logged; database role cannot execute `UPDATE` or `DELETE` on `security_audit_logs`. |
| **`SYS-REQ-10`** | NFR — Reliability & Quality | P1 | **Fault Tolerance, Consistency & Reproducibility:** The platform shall recover from Flink TaskManager/broker restarts via checkpointing with idempotent persistence, launch via a single `docker-compose up -d` command, and maintain strict automated test quality gates. | Zero unrecovered data loss after simulated Flink restart; clean startup from scratch in `< 120 s`; JaCoCo line coverage `>= 80%` on `c2-core` and 100% domain layer isolation verified via ArchUnit/unit tests. |

---

## 3. Requirements Traceability Matrix (RTM)

| Req ID | Architectural Component(s) | Test Level(s) | Mapped Test Case(s) | Verification Criteria |
| :--- | :--- | :--- | :--- | :--- |
| `SYS-REQ-01` | `telemetry-simulator`, Kafka KRaft (`telemetry.raw.*`), `stream-processor` | Integration | `TC-09` | Partition affinity by `icao24`/`mmsi`; strictly increasing `event_time` per `track_id` in `telemetry.normalized`. |
| `SYS-REQ-02` | `stream-processor` (Parse & STANAG 4778 Verifier), `dlq.telemetry.invalid` | Unit, Integration | `TC-02`, `TC-07` | Corrupted NMEA/JSON and tampered signatures appear in DLQ with correct `x-dlq-reason`; valid traffic continues unaffected. |
| `SYS-REQ-03` | `stream-processor` (Broadcast State JTS Evaluator), `alerts.geofence.violation`, `c2-core` | Integration, System | `TC-05`, `TC-06`, `TC-09` | Vessel polygon entry emits `GEOFENCE_ENTRY` in `< 500 ms`; dynamic polygon edits take effect without job restart. |
| `SYS-REQ-04` | `stream-processor` (60s/10s Sliding Window Operator) | Unit, Integration | `TC-08` | Injected 85-knot vessel and impossible altitude spike produce `SPEED_ANOMALY` / `ALTITUDE_ANOMALY` alerts. |
| `SYS-REQ-05` | `c2-core` (`StanagDominancePolicy`, JWT ABAC, STOMP `ChannelInterceptor`), PostGIS RLS | Unit, Integration | `TC-01`, `TC-03`, `TC-04` | `UNCLASSIFIED` user receives zero `NATO_SECRET` tracks via REST/SQL/WebSocket; direct lookup returns `404`. |
| `SYS-REQ-06` | `c2-core` (GeoJSON Controllers, STOMP Broker), `cop-frontend` | Integration, System | `TC-03`, `TC-06`, `TC-09` | Valid GeoJSON `FeatureCollection`, OpenAPI schema compliance, live STOMP delivery on classification-scoped topics. |
| `SYS-REQ-07` | `batch-analytics` (Apache Spark), MinIO (Parquet / Iceberg) | System | `TC-10` | Parquet files written under exact `domain=.../classification=.../event_date=.../hour=...` paths with exact row counts. |
| `SYS-REQ-08` | Kafka, Flink, `c2-core` (Java 21 Virtual Threads), Redis 7, PostGIS | Performance | `TC-11` | `>= 5,000 events/sec` sustained for 5 min; p99 geofence alert latency `< 500 ms`; zero Virtual Thread pinning warnings. |
| `SYS-REQ-09` | `c2-core` (`AuditLogJdbcAdapter`), PostGIS `security_audit_logs` | Integration, System | `TC-03`, `TC-04`, `TC-12` | All `DENY` events recorded with `correlation_id`; SQL `UPDATE`/`DELETE` attempts on `security_audit_logs` fail with permission error. |
| `SYS-REQ-10` | Docker Compose stack, Flink RocksDB Checkpointing, CI/CD + JaCoCo | Integration, System | `TC-09`, `TC-12` | Flink resumes from MinIO checkpoint without duplicate alerts; CI passes Testcontainers suite with `>= 80%` JaCoCo coverage. |

---

## 4. Executable Test Scenarios (`TC-01` .. `TC-12`)

### `TC-01` — STANAG 4774 Classification Dominance & Releasability Policy
* **Maps to:** `SYS-REQ-05`
* **Test Level:** Unit (JUnit 5 — pure `domain` layer, zero Spring context)
* **Preconditions:** `StanagDominancePolicy` instantiated with standard 4-tier `ClassificationLevel` lattice.
* **Test Steps:**
  1. Evaluate access matrix across all 16 pairs of `(subjectClearance, objectClassification)` from `UNCLASSIFIED` to `NATO_SECRET`.
  2. Evaluate releasability intersection: `NATO_SECRET` subject with `releasable_groups = ["NATO"]` requests an object tagged `NATO_CONFIDENTIAL` with `releasable_to = ["TUR_EYES_ONLY"]`.
* **Expected Result:**
  * Access is granted **only** when `subject.rank >= object.rank` AND releasability sets intersect (or object is `PUBLIC`).
  * Step 2 returns `DENY` despite higher clearance rank because releasability compartment does not match.

---

### `TC-02` — STANAG 4778 Cryptographic Binding Tamper Detection
* **Maps to:** `SYS-REQ-02`, `SYS-REQ-05`
* **Test Level:** Unit & Component (JUnit 5 + Flink Operator Harness)
* **Preconditions:** Valid signed telemetry envelope tagged `NATO_SECRET` generated by `telemetry-simulator` signing routine.
* **Test Steps:**
  1. Intercept the serialized JSON message and mutate `confidentialityLabel.classification` from `NATO_SECRET` to `UNCLASSIFIED` (classification downgrade attack) without re-signing.
  2. Submit the tampered message to Flink's `StanagBindingVerifier` operator.
  3. Submit a second message where `payload.latitude` is altered by `0.01` degrees after signing.
* **Expected Result:**
  * Both tampered messages fail `SHA-256` digest / `HMAC-SHA256` signature verification.
  * Neither message reaches `telemetry.normalized`.
  * Both messages are emitted to the DLQ side output (`dlq.telemetry.invalid`) with header `x-dlq-reason=STANAG_SIGNATURE_INVALID`.

---

### `TC-03` — Unauthorized User Cannot View `NATO_SECRET` Aircraft (ABAC + PostGIS RLS Verification)
* **Maps to:** `SYS-REQ-05`, `SYS-REQ-06`, `SYS-REQ-09`
* **Test Level:** Integration (Spring Boot `@SpringBootTest` + Testcontainers `postgis/postgis:16-3.4`)
* **Preconditions:**
  * PostGIS contains two airborne tracks inside bounding box `26.0,37.0,28.0,39.5`:
    * `ADSB:4BA110` (`THY421`, `UNCLASSIFIED`, `releasable_to=["PUBLIC"]`)
    * `ADSB:4BA9C2` (`TUAF104`, `NATO_SECRET`, `releasable_to=["NATO","TUR"]`)
  * Demo JWT tokens obtained for `observer_unclass` (`UNCLASSIFIED`), `analyst_conf` (`NATO_CONFIDENTIAL`), and `commander_secret` (`NATO_SECRET`).
* **Test Steps:**
  1. Call `GET /api/v1/tracks?bbox=26.0,37.0,28.0,39.5&domain=AIR` as `observer_unclass`.
  2. Call `GET /api/v1/tracks?bbox=26.0,37.0,28.0,39.5&domain=AIR` as `analyst_conf`.
  3. Call `GET /api/v1/tracks?bbox=26.0,37.0,28.0,39.5&domain=AIR` as `commander_secret`.
  4. Call `GET /api/v1/tracks/ADSB:4BA9C2/history` as `observer_unclass`.
  5. Verify PostgreSQL RLS directly by executing a raw `SELECT track_id FROM track_positions` inside a transaction with `SET LOCAL app.current_clearance_rank = '0'`.
* **Expected Result:**
  * Step 1 & Step 2 return HTTP `200` GeoJSON containing **only** `ADSB:4BA110`; `ADSB:4BA9C2` is completely absent.
  * Step 3 returns HTTP `200` GeoJSON containing **both** `ADSB:4BA110` and `ADSB:4BA9C2`.
  * Step 4 returns HTTP `404 Not Found` (`AEGIS_RES_404`, preventing existence-oracle leakage) and inserts a `decision='DENY'` row into `security_audit_logs`.
  * Step 5 returns only `ADSB:4BA110`, proving database-level RLS isolation independent of Java code.

---

### `TC-04` — STOMP WebSocket Subscription Rejection on Classified Channel
* **Maps to:** `SYS-REQ-05`, `SYS-REQ-09`
* **Test Level:** Integration (Spring WebSocket STOMP Test Client + Testcontainers PostGIS)
* **Preconditions:** `c2-core` running with `StanagChannelInterceptor` active on `/ws/cop`.
* **Test Steps:**
  1. Open STOMP session authenticated with `observer_unclass` JWT (`UNCLASSIFIED`).
  2. Subscribe to `/topic/tracks.unclassified`.
  3. Attempt to subscribe to `/topic/tracks.secret` and `/topic/alerts.confidential`.
  4. Publish a `NATO_SECRET` track update internally via `StompBroadcastAdapter`.
* **Expected Result:**
  * Subscription to `/topic/tracks.unclassified` succeeds.
  * Subscriptions to `/topic/tracks.secret` and `/topic/alerts.confidential` are rejected by `StanagChannelInterceptor` with an error frame (`AEGIS_SEC_403`).
  * `observer_unclass` receives zero frames from the `NATO_SECRET` broadcast.
  * Two `DENY` records with `action='STOMP_SUBSCRIBE'` appear in `security_audit_logs`.

---

### `TC-05` — Maritime Vessel (`AIS`) Geofence Incursion Alert Latency `< 500 ms`
* **Maps to:** `SYS-REQ-03`
* **Test Level:** Integration / System (Testcontainers Kafka KRaft + PostGIS + Apache Flink)
* **Preconditions:**
  * Active `MARITIME_EXCLUSION` polygon `MEZ-AEGEAN-04` (`NATO_CONFIDENTIAL`) seeded in PostGIS and broadcast on `control.geofence.updates`.
  * Vessel `AIS:271044812` initially reporting positions outside `MEZ-AEGEAN-04`.
* **Test Steps:**
  1. Record monotonic ingestion timestamp $t_0$ and publish an AIS position for `AIS:271044812` strictly inside `MEZ-AEGEAN-04` to `telemetry.raw.ais`.
  2. Consume from `alerts.geofence.violation` and record receipt timestamp $t_1$.
  3. Publish 3 additional consecutive positions inside the same polygon within 15 seconds.
* **Expected Result:**
  * Exactly one `GEOFENCE_ENTRY` alert is emitted for `AIS:271044812` referencing `MEZ-AEGEAN-04` with `severity = CRITICAL`.
  * End-to-end processing latency `(t1 - t0) < 500 ms` (verified over 50 repeated runs, checking p99 `< 500 ms`).
  * Step 3 emits **zero** duplicate `GEOFENCE_ENTRY` alerts while the vessel remains inside the polygon (dwell state suppression verified).

---

### `TC-06` — Dynamic Geofence Polygon Creation & Hot Broadcast to Flink
* **Maps to:** `SYS-REQ-03`, `SYS-REQ-06`
* **Test Level:** Integration (Testcontainers Kafka + PostGIS + Flink + `c2-core`)
* **Preconditions:** Flink streaming job running continuously with existing geofences loaded.
* **Test Steps:**
  1. Authenticate as `analyst_conf` and attempt `POST /api/v1/geofences` with a new `NO_FLY_ZONE` polygon (`NFZ-BLACKSEA-09`, altitude `0–15,000 m`).
  2. Authenticate as `commander_secret` and submit the same `POST /api/v1/geofences`.
  3. Wait `2 seconds` (without restarting Flink), then emit an airborne track `ADSB:4BA777` at altitude `5,000 m` inside `NFZ-BLACKSEA-09`.
  4. Emit a second track `ADSB:4BA778` at identical lat/lon but altitude `18,000 m` (above `max_altitude_m`).
* **Expected Result:**
  * Step 1 fails with HTTP `403 Forbidden` (`AEGIS_SEC_403`).
  * Step 2 succeeds with HTTP `201 Created`, persists polygon in PostGIS, and publishes to `control.geofence.updates`.
  * Step 3 triggers a `GEOFENCE_ENTRY` alert for `ADSB:4BA777`.
  * Step 4 triggers **no** alert because `18,000 m > 15,000 m` (3D altitude band check verified).

---

### `TC-07` — Malformed AIS NMEA & Invalid JSON Routing to Dead Letter Queue (DLQ)
* **Maps to:** `SYS-REQ-02`
* **Test Level:** Integration (Testcontainers Kafka KRaft + Apache Flink)
* **Preconditions:** Flink pipeline consuming `telemetry.raw.ais` and `telemetry.raw.adsb`.
* **Test Steps:**
  1. Produce a corrupted AIS NMEA sentence with an invalid checksum (`!AIVDM,1,1,,B,13u?etPv2;0n:dDPwUM1U1Cb069D,0*FF`) to `telemetry.raw.ais`.
  2. Produce a truncated JSON string (`{"payload": {"latitude": 99.5`) to `telemetry.raw.adsb`.
  3. Produce a syntactically valid JSON ADS-B message with out-of-bounds coordinates (`latitude = 124.0, longitude = 27.1`) to `telemetry.raw.adsb`.
  4. Immediately follow with 10 valid ADS-B and AIS messages.
* **Expected Result:**
  * All 3 invalid records appear in `dlq.telemetry.invalid` with headers `x-dlq-reason` set to `MALFORMED_NMEA`, `SCHEMA_VIOLATION`, and `COORDINATE_OUT_OF_RANGE` respectively, plus `x-original-topic`.
  * All 10 subsequent valid messages are processed normally into `telemetry.normalized` with zero job restarts.

---

### `TC-08` — Kinematic Speed & Altitude Spoofing Detection (60s Sliding Window)
* **Maps to:** `SYS-REQ-04`
* **Test Level:** Unit / Component (Flink Event-Time Test Harness with Advancing Watermarks)
* **Preconditions:** Sliding window operator configured with `size = 60s, slide = 10s`.
* **Test Steps:**
  1. Feed a nominal maritime vessel `AIS:271000101` moving smoothly at `14 knots` over 90 seconds of event time.
  2. Feed a spoofed maritime vessel `AIS:271000999` reporting `12 knots` at $t=0$ and jumping `2.5 nautical miles` in `10 seconds` (implied speed `> 80 knots`, reported `68 knots`).
  3. Feed an aircraft `ADSB:4BA555` climbing `10,000 meters` in `5 seconds`.
* **Expected Result:**
  * Zero anomaly alerts generated for `AIS:271000101`.
  * `SPEED_ANOMALY` / `SPOOFING_SUSPECTED` alert emitted for `AIS:271000999`.
  * `ALTITUDE_ANOMALY` alert emitted for `ADSB:4BA555`.

---

### `TC-09` — End-to-End Pipeline Integration Test via Testcontainers (Kafka + PostGIS + Redis)
* **Maps to:** `SYS-REQ-01`, `SYS-REQ-03`, `SYS-REQ-06`, `SYS-REQ-10`
* **Test Level:** Integration (JUnit 5 + Testcontainers `KafkaContainer` [KRaft], `PostgreSQLContainer` [PostGIS 16-3.4], `GenericContainer` [Redis 7])
* **Preconditions:** Clean ephemeral Testcontainers environment; Flyway migrations automatically applied to PostGIS.
* **Test Steps:**
  1. Seed one `NO_FLY_ZONE` polygon into PostGIS via `c2-core` REST API as `commander_secret`.
  2. Publish an ordered sequence of 20 ADS-B messages for `ADSB:4BA333` (first 10 outside polygon, next 10 inside polygon) to `telemetry.raw.adsb`.
  3. Execute stream processing pipeline into `telemetry.normalized` and `alerts.geofence.violation` consumed by `c2-core`.
  4. Query Redis (`track:latest:ADSB:4BA333`), PostGIS (`track_positions` & `geofence_alerts`), and REST `GET /api/v1/tracks/ADSB:4BA333/history`.
* **Expected Result:**
  * All 20 points are persisted in PostGIS in exact chronological order with valid `ST_SRID(position) = 4326`.
  * Redis holds the 20th (latest) coordinate with TTL `<= 300s`.
  * `geofence_alerts` contains the incursion record linked by foreign key to the seeded `zone_id`.
  * GeoJSON history endpoint returns a valid 20-vertex `LineString` matching the exact ingested trajectory.

---

### `TC-10` — Apache Spark Lakehouse Archival & Classification Partitioning on MinIO
* **Maps to:** `SYS-REQ-07`
* **Test Level:** System (Docker Compose with MinIO + Apache Spark + Kafka)
* **Preconditions:** `telemetry.normalized` contains `2,000` `UNCLASSIFIED` air records and `500` `NATO_SECRET` maritime records for `event_date=2026-12-03, hour=08`.
* **Test Steps:**
  1. Trigger the `services/batch-analytics` Spark archival job targeting the `08:00–09:00 UTC` batch window.
  2. Inspect MinIO bucket `aegisc2-lakehouse/warehouse/aegisc2/telemetry_archive/data/` directory layout.
  3. Query the resulting Iceberg table using Spark SQL grouped by `(domain, classification)`.
* **Expected Result:**
  * Parquet files exist strictly under:
    * `domain=AIR/classification=UNCLASSIFIED/event_date=2026-12-03/hour=08/`
    * `domain=MARITIME/classification=NATO_SECRET/event_date=2026-12-03/hour=08/`
  * Zero `NATO_SECRET` rows exist inside any `UNCLASSIFIED` partition directory.
  * Spark SQL counts reconcile exactly: `2,000` (`AIR / UNCLASSIFIED`) and `500` (`MARITIME / NATO_SECRET`).

---

### `TC-11` — High-Throughput Load & Latency SLA Benchmark (Virtual Threads + Streaming)
* **Maps to:** `SYS-REQ-08`
* **Test Level:** Performance (Telemetry Simulator Load Profile + k6 / JMeter REST+WS Harness)
* **Preconditions:** Full Docker Compose stack running with JVM flag `-Djdk.tracePinnedThreads=short` enabled on `c2-core`.
* **Test Steps:**
  1. Configure `telemetry-simulator` to emit `5,000 events/sec` (3,000 ADS-B + 2,000 AIS, including 5% geofence incursion tracks) continuously for `5 minutes` (`1,500,000` total events).
  2. Simultaneously drive `200` concurrent COP API clients querying `GET /api/v1/tracks` every `2 seconds` and holding active STOMP WebSocket sessions.
  3. Collect Kafka consumer lag, Flink end-to-end `latency_ms` distribution, HTTP p95 latency, and JVM logs.
* **Expected Result:**
  * Sustained ingestion and processing rate `>= 5,000 events/sec` with stable Kafka consumer lag (`< 2,000` messages steady-state).
  * Geofence violation alert latency p99 `< 500 ms`.
  * `GET /api/v1/tracks` p95 response time `< 150 ms` with `0%` HTTP 5xx errors.
  * Zero carrier-thread pinning stack traces logged under `-Djdk.tracePinnedThreads=short`.

---

### `TC-12` — Immutable Audit Log Protection & Flink Checkpoint Fault Recovery
* **Maps to:** `SYS-REQ-09`, `SYS-REQ-10`
* **Test Level:** System (Chaos / Resilience & Database Security Test)
* **Preconditions:** Full stack running with Flink RocksDB checkpointing enabled to MinIO (`10 s` interval) and active telemetry stream.
* **Test Steps:**
  1. Connect to PostGIS using the `c2-core` application database role and attempt `DELETE FROM security_audit_logs;` and `UPDATE security_audit_logs SET decision = 'ALLOW';`.
  2. Wait for at least two completed Flink checkpoints in MinIO.
  3. Force-kill the Flink TaskManager container (`docker kill aegisc2-flink-tm`) while `telemetry-simulator` continues publishing tracks, then restart the TaskManager container.
  4. Verify checkpoint restoration and compare total emitted unique event IDs against persisted tracks/alerts after stabilization.
* **Expected Result:**
  * Both `DELETE` and `UPDATE` SQL commands on `security_audit_logs` are rejected by PostgreSQL with `permission denied for table security_audit_logs`.
  * Flink automatically restores from the latest MinIO checkpoint, resumes consumption from committed Kafka offsets, and processes queued messages with zero data loss and zero duplicate geofence alerts.

---

## 5. CI/CD Quality Gates (Phase 5 Enforcement)

Every pull request targeting `main` must satisfy all automated V-Model verification gates in `.github/workflows/ci.yml`:

1. **Static Analysis & Architecture Guard:** Checkstyle / Spotless formatting, Python `ruff` + `mypy`, TypeScript `tsc --noEmit` + ESLint, and ArchUnit test confirming `com.aegisc2.core.domain` has zero Spring/JPA/Kafka imports.
2. **Unit Test Gate:** JUnit 5 + Mockito (`c2-core`, `stream-processor`) and `pytest` (`telemetry-simulator`, `batch-analytics`) pass 100%.
3. **Code Coverage Gate:** JaCoCo enforces `>= 80%` line coverage and `>= 75%` branch coverage on `services/c2-core`.
4. **Integration Test Gate:** Testcontainers suite (`TC-03`, `TC-04`, `TC-05`, `TC-07`, `TC-09`) executes against real Kafka KRaft and PostGIS 16-3.4 containers with zero flaky retries.
5. **Traceability Gate:** Pull request description cites target `SYS-REQ-XX` and `TC-XX` identifiers.
