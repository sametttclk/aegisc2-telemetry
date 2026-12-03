# PROJECT.md — AegisC2 Telemetry Engineering Constitution

> **Document Status:** Phase 0 — Architecture & Specification Baseline (Pre-Implementation)  
> **Project:** `aegisc2-telemetry`  
> **Repository:** `https://github.com/sametttclk/aegisc2-telemetry.git`  
> **Methodology:** V-Model Systems Engineering & Hexagonal Architecture (Ports and Adapters)

---

## 1. Mission Statement & System Vision

`aegisc2-telemetry` is a defense-grade **Command and Control (C2)** and **Common Operational Picture (COP)** telemetry processing platform. It ingests high-frequency, multi-domain positional tracks from airborne (**ADS-B**) and maritime (**AIS**) platforms, executes real-time spatial and kinematic stream analytics, enforces **NATO STANAG 4774 / 4778** confidentiality metadata labeling with **Attribute-Based Access Control (ABAC)**, and archives historical operational data into an analytical Lakehouse.

The system is engineered to demonstrate production-grade defense systems architecture: deterministic low-latency geofence alerting (`< 500 ms` p99), cryptographic label-to-data binding, strict multi-level security isolation, clean domain boundaries, and V-Model verifiable requirements.

---

## 2. Scope & System Boundaries

### 2.1 In-Scope Capabilities
1. **Multi-Domain Telemetry Simulation:** Python-based deterministic and stochastic generator emitting ADS-B (JSON/SBS-like) and AIS (NMEA 0183 / JSON) messages with scenario-driven trajectories, restricted-zone incursions, kinematic anomalies, and intentionally malformed packets.
2. **Event Streaming & Real-Time Analytics:** Apache Kafka (KRaft mode) backbone with Apache Flink performing event-time watermarking, tumbling/sliding window aggregations, kinematic anomaly detection, STANAG 4778 integrity verification, and real-time geofence violation alerting.
3. **C2 Core Backend Services:** Java 21 (Virtual Threads) & Spring Boot 3.x service structured under strict Hexagonal Architecture, exposing GeoJSON REST APIs, STOMP/WebSocket live feeds, and OpenAPI 3.1 contracts.
4. **Multi-Level Security (STANAG 4774 / 4778):** Mandatory confidentiality metadata envelope on every telemetry record, enforced via Spring Security JWT + ABAC, STOMP subscription interceptors, and PostgreSQL Row-Level Security (RLS), backed by an immutable audit trail.
5. **Spatial Storage, Caching & Lakehouse:** PostgreSQL 16 + PostGIS 3.4 for authoritative spatial state, Redis 7 for hot track state and active alert caching, and Apache Spark batch pipelines writing partitioned Apache Iceberg / Parquet datasets to MinIO (S3-compatible).
6. **Common Operational Picture (COP) Frontend:** React 18 + TypeScript tactical interface using Tailwind CSS, shadcn/ui, Leaflet (2D tactical map), and CesiumJS (3D geospatial globe) with clean, high-contrast light/dark operational themes.
7. **Verification & Reproducibility:** Single-command Docker Compose orchestration, JUnit 5 + Mockito unit suites, Testcontainers (Kafka + PostGIS) integration tests, JaCoCo coverage enforcement, and CI/CD pipelines.

### 2.2 Explicitly Out-of-Scope (Non-Goals)
* Direct hardware RF/SDR antenna demodulation (simulated via `telemetry-simulator`).
* Hardware Security Module (HSM) integration or real NATO PKI certificate authorities (simulated using local cryptographic keys and JWT/HMAC-SHA256 signing in compliance with STANAG 4778 binding mechanics).
* Kinetic weapons direction, fire-control loops, or real-time MIL-STD-6016 (Link 16) radio waveform modulation.
* Multi-region Kubernetes federation (Phase 0–5 targets single-host Docker Compose with cloud-native readiness).

---

## 3. Canonical Monorepo Directory Structure

All implementation phases **must** strictly conform to the following repository layout:

```text
aegisc2-telemetry/
├── PROJECT.md                          # Project constitution, AI agent rules, phase roadmap
├── README.md                           # Portfolio overview, architecture summary, quick start
├── ARCHITECTURE.md                     # C4 diagrams, data topology, schemas, STANAG & APIs
├── V_MODEL_TEST_PLAN.md                # Requirements (SYS-REQ), RTM, test cases (TC-01..12)
├── docker-compose.yml                  # Full-stack single-command orchestration
├── .github/
│   └── workflows/
│       └── ci.yml                      # Build, lint, unit, Testcontainers & JaCoCo gates
├── services/
│   ├── telemetry-simulator/            # Python 3.11+ ADS-B & AIS scenario stream producer
│   │   ├── pyproject.toml
│   │   ├── Dockerfile
│   │   ├── src/simulator/
│   │   │   ├── generators/             # ADS-B & AIS trajectory/NMEA generators
│   │   │   ├── security/               # STANAG 4774/4778 envelope builder & HMAC signer
│   │   │   ├── scenarios/              # Geofence incursion, spoofing, DLQ fault scenarios
│   │   │   └── producer.py             # Confluent/Kafka producer client
│   │   └── tests/
│   ├── stream-processor/               # Apache Flink (Java 21) real-time CEP & geofencing
│   │   ├── pom.xml
│   │   ├── Dockerfile
│   │   └── src/
│   │       ├── main/java/com/aegisc2/stream/
│   │       │   ├── jobs/               # TelemetryPipelineJob entry point
│   │       │   ├── operators/          # Deserialization, STANAG verify, windowing, geofence
│   │       │   ├── model/              # Canonical event & alert records
│   │       │   └── sinks/              # Kafka alert/DLQ, PostGIS, Redis sinks
│   │       └── test/
│   ├── batch-analytics/                # Apache Spark (PySpark) Lakehouse archival & analytics
│   │   ├── pyproject.toml
│   │   ├── Dockerfile
│   │   └── src/batch/
│   │       ├── jobs/                   # Cold archival to MinIO Parquet/Iceberg, daily summaries
│   │       └── schemas/
│   └── c2-core/                        # Java 21 (Virtual Threads), Spring Boot 3.x Backend
│       ├── pom.xml
│       ├── Dockerfile
│       └── src/
│           ├── main/java/com/aegisc2/core/
│           │   ├── domain/             # Pure Java domain models, value objects, STANAG rules
│           │   ├── application/
│           │   │   ├── port/in/        # Use-case input ports (interfaces)
│           │   │   ├── port/out/       # Repository, cache, messaging, audit output ports
│           │   │   └── service/        # Domain use-case orchestrators
│           │   └── adapter/
│           │       ├── in/web/         # REST GeoJSON controllers, OpenAPI, RFC 9457 errors
│           │       ├── in/websocket/   # STOMP controllers & ABAC ChannelInterceptor
│           │       ├── in/messaging/   # Kafka consumers (tracks & geofence alerts)
│           │       └── out/persistence/# PostGIS JPA/JDBC + RLS context setter, Redis adapter
│           ├── main/resources/
│           │   ├── application.yml
│           │   └── db/migration/       # Flyway SQL migrations (PostGIS DDL + RLS policies)
│           └── test/                   # JUnit 5, Mockito, Testcontainers (Kafka + PostGIS)
├── apps/
│   └── cop-frontend/                   # React 18, TypeScript, Tailwind, shadcn/ui, Leaflet/Cesium
│       ├── package.json
│       ├── Dockerfile
│       └── src/
│           ├── components/
│           │   ├── map/                # 2D Leaflet & 3D CesiumJS tactical map views
│           │   ├── panels/             # Track inspector, alert console, geofence manager
│           │   └── layout/             # Classification banner, theme switch, header
│           ├── services/               # Typed REST client & STOMP WebSocket manager
│           ├── store/                  # Real-time track & alert state store
│           └── types/                  # GeoJSON, STANAG, Alert TypeScript contracts
├── infra/
│   └── docker/
│       ├── postgres/init/              # PostGIS extension & bootstrap scripts
│       ├── kafka/                      # KRaft topic provisioning scripts
│       └── minio/                      # Bucket creation & retention policies
└── docs/
    ├── adr/                            # Architecture Decision Records (ADR-001+)
    └── schemas/                        # JSON Schemas, STANAG 4774 XSD profile, OpenAPI YAML
```

---

## 4. AI Agent & Engineering Governance Rules

When transitioning from Phase 0 to implementation phases (Phase 1–5), all human contributors and autonomous AI coding agents **must** adhere to these non-negotiable engineering boundaries:

### 4.1 Architectural & Code Quality Rules
1. **Strict Hexagonal Isolation (`c2-core`):**
   * The `domain` package must have **zero** dependencies on Spring Framework (`org.springframework.*`), Jakarta Persistence (`jakarta.persistence.*`), Jackson, or Kafka client libraries.
   * All external interactions must cross explicit `application.port.in` and `application.port.out` interfaces.
2. **Java 21 Virtual Threads Discipline:**
   * Enable `spring.threads.virtual.enabled=true`.
   * Never introduce `synchronized` blocks around blocking I/O (JDBC, HTTP, Redis) to prevent carrier-thread pinning; use `ReentrantLock` when mutual exclusion is required.
3. **Defense-in-Depth Security (No Security Shortcuts):**
   * Never bypass STANAG 4774/4778 clearance checks with hardcoded admin overrides in query paths.
   * Every database read on classified tables must execute within a transaction that sets PostgreSQL session context (`app.current_clearance_rank`, `app.current_releasable_groups`) for Row-Level Security (RLS).
   * Never return `404` vs `403` inconsistently in a way that leaks the existence of higher-classification tracks (existence oracle prevention).
4. **Data Contract Fidelity:**
   * All Kafka topics, JSON/XML envelopes, PostGIS column types, and REST/STOMP paths must match `ARCHITECTURE.md` verbatim. Any contract change requires updating `ARCHITECTURE.md` and `V_MODEL_TEST_PLAN.md` in the same pull request.
5. **Tactical UI Discipline (`cop-frontend`):**
   * Strictly adhere to a clean, high-contrast, institutional light/dark tactical design system using Tailwind CSS and shadcn/ui.
   * **Prohibited:** Neon glow effects, glassmorphism gimmicks, decorative gradients, or UI emojis. Use crisp iconography (e.g., Lucide icons, NATO APP-6 / MIL-STD-2525 inspired vector symbology), clear classification banners, and monospace telemetry readouts.
6. **Zero Unverified Claims & Mandatory Traceability:**
   * Every feature pull request must cite the relevant `SYS-REQ-XX` requirement ID(s) and include automated tests mapped to `TC-XX` in `V_MODEL_TEST_PLAN.md`.
   * Minimum unit/integration code coverage threshold for `c2-core` is **80% line coverage** enforced via JaCoCo.

### 4.2 Phase 0 Guardrail
* **No application source code** (`.java`, `.py`, `.ts`, `.tsx`, `pom.xml`, `package.json`, `Dockerfile`) may be committed during Phase 0. Phase 0 ends once the four root specification documents are reviewed and baselined.

---

## 5. Phased Implementation Roadmap (Phase 1 – Phase 5)

Each phase concludes with an explicit **Exit Gate** before the subsequent phase begins.

| Phase | Name | Primary Deliverables | Exit Gate (Definition of Done) |
| :--- | :--- | :--- | :--- |
| **Phase 0** | **Specification & Architecture Baseline** | `PROJECT.md`, `README.md`, `ARCHITECTURE.md`, `V_MODEL_TEST_PLAN.md`. | All 4 documents mutually consistent, reviewed, and committed to `main`. |
| **Phase 1** | **Infrastructure & Telemetry Simulator** | `docker-compose.yml` (Kafka KRaft, PostgreSQL 16 + PostGIS, Redis 7, MinIO), topic bootstrap scripts, `services/telemetry-simulator` (Python 3.11+) producing valid ADS-B/AIS streams with STANAG 4774/4778 envelopes, incursion routes, and fault-injection packets. | `docker compose up -d` starts all infrastructure healthy; simulator sustains >= 1,000 msg/s to `telemetry.raw.adsb` & `telemetry.raw.ais` verified via Kafka consumer inspection. |
| **Phase 2** | **Kafka, Flink Stream Processing & Spark Lakehouse** | `services/stream-processor` (Apache Flink) with event-time watermarks, STANAG 4778 validation + DLQ side output (`dlq.telemetry.invalid`), 10s tumbling & 60s/10s sliding windows, Broadcast State spatial geofencing (`alerts.geofence.violation`), and `services/batch-analytics` (Apache Spark) archiving Parquet/Iceberg partitions to MinIO. | Malformed packets route to DLQ; vessel geofence incursion generates alert in `< 500 ms`; Spark batch job writes partitioned Parquet files queryable in MinIO. |
| **Phase 3** | **Java 21 C2 Core, PostGIS & STANAG ABAC** | `services/c2-core` (Spring Boot 3.x, Virtual Threads, Hexagonal Architecture), Flyway PostGIS DDL + RLS policies, Redis hot cache, JWT + ABAC security filters, GeoJSON REST APIs, OpenAPI/Swagger, STOMP WebSocket broker with `ChannelInterceptor`, and immutable `security_audit_logs`. | Unclassified user cannot view `NATO_SECRET` tracks via REST or WebSocket; `NATO_SECRET` commander manages geofences and audits access; OpenAPI spec live at `/swagger-ui.html`. |
| **Phase 4** | **React / Leaflet / CesiumJS COP Frontend** | `apps/cop-frontend` (React 18, TypeScript, Tailwind, shadcn/ui) with 2D Leaflet & 3D CesiumJS toggle, live STOMP track rendering, geofence polygon drawing/overlay, alert triage console, role switcher (demo auth), and light/dark tactical themes with top/bottom classification banners. | Live simulated air/sea tracks move smoothly in 2D and 3D; switching demo users immediately enforces classification visibility; geofence alerts surface visually in `< 500 ms` from generation. |
| **Phase 5** | **V-Model Verification, Performance & CI/CD** | Full JUnit 5 + Mockito + Testcontainers (Kafka & PostGIS) test suite covering `TC-01`..`TC-12`, throughput/latency load test (`>= 5,000 events/sec`), JaCoCo >= 80% coverage report, and GitHub Actions CI workflow (`.github/workflows/ci.yml`). | 100% of `SYS-REQ-01`..`SYS-REQ-10` verified in RTM; CI pipeline green on clean checkout; tagged `v1.0.0` release. |

---

## 6. Cross-Document Navigation

* **[README.md](./README.md)** — Executive overview, high-level architecture diagram, technology rationale, quick start, and demo credentials.
* **[ARCHITECTURE.md](./ARCHITECTURE.md)** — C4 diagrams (C1–C3), Kafka & Flink streaming topology, STANAG 4774/4778 security architecture, PostGIS/MinIO schemas, and REST/WebSocket contracts.
* **[V_MODEL_TEST_PLAN.md](./V_MODEL_TEST_PLAN.md)** — System requirements (`SYS-REQ-01`..`SYS-REQ-10`), Requirements Traceability Matrix (RTM), and executable test specifications (`TC-01`..`TC-12`).
