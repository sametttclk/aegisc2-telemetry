# AegisC2 Telemetry

**Real-Time Multi-Domain Command & Control (C2) Telemetry Pipeline and Common Operational Picture (COP) Platform**

[![Phase](https://img.shields.io/badge/Phase-0%20Specification%20Baseline-1f4e79?style=flat-square)](./PROJECT.md)
[![Java](https://img.shields.io/badge/Java-21%20Virtual%20Threads-b07219?style=flat-square)](./ARCHITECTURE.md)
[![Streaming](https://img.shields.io/badge/Streaming-Kafka%20KRaft%20%2B%20Flink-231f20?style=flat-square)](./ARCHITECTURE.md)
[![Spatial](https://img.shields.io/badge/Spatial-PostGIS%20%2B%20Leaflet%20%2B%20CesiumJS-2e7d32?style=flat-square)](./ARCHITECTURE.md)
[![Security](https://img.shields.io/badge/Security-STANAG%204774%20%2F%204778%20ABAC-8b0000?style=flat-square)](./ARCHITECTURE.md)

---

## Executive Summary

`aegisc2-telemetry` is a defense-grade **Command and Control (C2)** data engineering and tactical visualization platform designed to ingest, validate, enrich, secure, and display high-frequency airborne (**ADS-B**) and maritime (**AIS**) telemetry in real time.

Built around a **Lambda/Kappa hybrid streaming-and-lakehouse architecture**, the platform processes live sensor streams with sub-500 ms geofence incursion alerting, enforces **NATO STANAG 4774 / 4778** confidentiality metadata labeling end-to-end via Attribute-Based Access Control (ABAC) and PostgreSQL Row-Level Security (RLS), archives historical operational data in Apache Parquet/Iceberg format on MinIO, and renders a unified 2D/3D **Common Operational Picture (COP)**.

> **Current Repository Stage:** Phase 0 (Pre-Implementation Specification Baseline). This repository currently contains the complete systems engineering constitution, architectural design, and V-Model verification plan prior to Phase 1 source code implementation. See [PROJECT.md](./PROJECT.md) for the phased roadmap.

---

## High-Level System Architecture

```mermaid
flowchart LR
    subgraph SIM["Telemetry Simulation Layer"]
        ADSB["ADS-B Air Track Generator\n(Python 3.11+)"]
        AIS["AIS Maritime NMEA Generator\n(Python 3.11+)"]
    end

    subgraph BROKER["Event Backbone — Apache Kafka (KRaft)"]
        T_RAW["telemetry.raw.adsb\ntelemetry.raw.ais"]
        T_NORM["telemetry.normalized"]
        T_ALERT["alerts.geofence.violation"]
        T_DLQ["dlq.telemetry.invalid"]
    end

    subgraph STREAM["Real-Time Processing — Apache Flink"]
        FLINK["Schema & STANAG 4778 Verifier\nTumbling (10s) & Sliding (60s/10s) Windows\nBroadcast State Spatial Geofencing"]
    end

    subgraph BATCH["Batch & Lakehouse Layer"]
        SPARK["Apache Spark\nCompaction & Cold Analytics"]
        MINIO[("MinIO (S3)\nApache Iceberg / Parquet")]
    end

    subgraph STORAGE["Operational State & Cache"]
        POSTGIS[("PostgreSQL 16 + PostGIS\nTracks, Polygons, Audit Logs\nRow-Level Security (RLS)")]
        REDIS[("Redis 7\nLatest Track Positions\nActive Alerts Cache")]
    end

    subgraph CORE["C2 Backend — Java 21 / Spring Boot 3.x"]
        C2["c2-core (Hexagonal Architecture)\nVirtual Threads + JWT/ABAC\nGeoJSON REST + STOMP WebSocket"]
    end

    subgraph UI["Common Operational Picture (COP)"]
        COP["React 18 + TypeScript\nTailwind + shadcn/ui\nLeaflet (2D) & CesiumJS (3D)"]
    end

    ADSB --> T_RAW
    AIS --> T_RAW
    T_RAW --> FLINK
    FLINK -->|"Valid Enriched Track"| T_NORM
    FLINK -->|"Incursion / Anomaly (<500ms)"| T_ALERT
    FLINK -->|"Malformed / Bad Signature"| T_DLQ

    T_NORM --> C2
    T_ALERT --> C2
    T_NORM --> SPARK
    SPARK --> MINIO

    C2 <--> POSTGIS
    C2 <--> REDIS
    POSTGIS -.->|"Geofence Polygon Updates"| FLINK

    C2 <-->|"REST GeoJSON & STOMP/WS\n(STANAG Filtered)"| COP
```

---

## Key Capabilities

* **Multi-Domain Ingestion:** Concurrent simulation and ingestion of airborne ADS-B (ICAO24) and maritime AIS (MMSI / NMEA 0183) telemetry partitioned by platform identity to guarantee per-track ordering.
* **Sub-500 ms Real-Time Geofencing & Anomaly Detection:** Apache Flink evaluates live trajectories against dynamic restricted-area polygons using Broadcast State spatial indexing and detects speed/altitude spoofing over 60-second sliding windows.
* **NATO STANAG 4774 / 4778 Multi-Level Security:** Every telemetry packet carries a cryptographically bound confidentiality metadata envelope (`UNCLASSIFIED`, `NATO_RESTRICTED`, `NATO_CONFIDENTIAL`, `NATO_SECRET`). Enforcement spans Flink signature verification, Spring Security ABAC, STOMP channel interceptors, and PostgreSQL Row-Level Security (RLS).
* **Fault Isolation via Dead Letter Queue (DLQ):** Corrupted NMEA sentences, out-of-bounds coordinates, or tampered STANAG 4778 signatures are deterministically diverted to `dlq.telemetry.invalid` with diagnostic headers without stalling live streams.
* **Cold Storage Lakehouse:** Apache Spark compacts normalized streams into classification-partitioned Apache Parquet / Iceberg datasets on MinIO for historical replay, compliance audits, and post-mission analytics.
* **2D/3D Tactical COP Interface:** Clean, high-contrast light/dark institutional web console with Leaflet (2D) and CesiumJS (3D) visualization, live track trajectories, geofence management, and role-scoped alert triage.

---

## Architectural Decisions & Tech Stack Rationale

| Domain | Selected Technology | Engineering Rationale |
| :--- | :--- | :--- |
| **Backend Runtime** | **Java 21 (Virtual Threads) & Spring Boot 3.x** | C2 backends handle thousands of concurrent STOMP WebSocket sessions alongside blocking JDBC (PostGIS) and Redis calls. Project Loom Virtual Threads deliver reactive-grade concurrency (`>= 5,000 events/sec`) with simple, debuggable imperative code and predictable stack traces, avoiding reactive callback complexity. |
| **Core Architecture** | **Hexagonal Architecture (Ports & Adapters)** | Isolates defense domain logic (STANAG dominance rules, track kinematics, alert lifecycle) from transport (Kafka, REST, STOMP) and storage (PostGIS, Redis). Enables fast, deterministic unit testing of security rules without framework overhead. |
| **Event Backbone** | **Apache Kafka (KRaft Mode)** | Eliminates ZooKeeper operational overhead while providing durable, partitioned, replayable commit logs. Keying partitions by `icao24` / `mmsi` guarantees strict chronological ordering per tracked entity across parallel consumers. |
| **Stream Processing** | **Apache Flink** | True record-at-a-time event-time streaming with watermark handling, checkpointed state, and Broadcast State joins. Unlike micro-batch engines, Flink reliably meets the `< 500 ms` p99 geofence violation detection SLA while supporting complex tumbling/sliding window kinematics. |
| **Batch & Lakehouse** | **Apache Spark + MinIO (Parquet / Iceberg)** | Decouples hot operational queries from historical analytics. Iceberg over S3-compatible MinIO provides ACID table snapshots, schema evolution, and partition pruning by `domain`, `classification`, and `event_date` on self-hosted infrastructure. |
| **Spatial Persistence** | **PostgreSQL 16 + PostGIS 3.4** | Industry-standard OGC-compliant spatial database (`SRID 4326`) with GiST spatial indexing, native GeoJSON (`ST_AsGeoJSON`), and PostgreSQL **Row-Level Security (RLS)** for database-enforced multi-level classification isolation. |
| **Hot Cache** | **Redis 7** | Sub-millisecond reads for latest known platform states (`track:latest:{id}`), geospatial bounding-box queries (`GEO`), and active unacknowledged alarm sets—shielding PostGIS from high-frequency map viewport refreshes. |
| **Security Standard** | **NATO STANAG 4774 / 4778 + JWT ABAC** | Directly models NATO interoperability standards for confidentiality metadata syntax (STANAG 4774) and cryptographic metadata-to-data binding (STANAG 4778). Prevents label spoofing/downgrade attacks and enforces need-to-know visibility across REST, WebSocket, and SQL layers. |
| **COP Frontend** | **React 18, TypeScript, Tailwind, shadcn/ui, Leaflet & CesiumJS** | Strict TypeScript contracts prevent telemetry rendering bugs. Leaflet delivers lightweight, crisp 2D tactical overlays while CesiumJS provides 3D altitude-aware air-picture visualization. shadcn/ui + Tailwind enforces an accessible, distraction-free light/dark institutional theme. |
| **Simulator** | **Python 3.11+** | Rapid, readable modeling of spherical kinematics (Great Circle / Haversine trajectories), NMEA 0183 checksum encoding, geofence incursion scripts, and fault-injection test harnesses. |
| **Verification** | **JUnit 5, Mockito, Testcontainers, JaCoCo** | Testcontainers executes integration tests against real PostGIS and Kafka KRaft containers—eliminating H2/mock spatial discrepancies—while JaCoCo enforces `>= 80%` coverage aligned with V-Model verification gates. |

---

## Quick Start (Target Local Deployment — Phase 1+)

> **Note:** `docker-compose.yml` and service source code will be introduced starting in **Phase 1**. The commands and topology below define the target single-command local runtime contract.

### Prerequisites
* Docker Engine 24+ & Docker Compose v2.20+
* Minimum 8 GB RAM allocated to Docker (12 GB recommended when running Flink + Spark concurrently)
* Git

### 1. Clone & Launch the Full Stack
```bash
git clone https://github.com/sametttclk/aegisc2-telemetry.git
cd aegisc2-telemetry

# Start full C2 stack (Kafka KRaft, PostGIS, Redis, MinIO, Flink, Spark, C2 Core, Simulator, COP UI)
docker-compose up -d

# Verify all containers report healthy status
docker-compose ps
```

### 2. Service Endpoints & Port Map

| Service | Container Name | Host Port | Purpose / Entry Point |
| :--- | :--- | :--- | :--- |
| **COP Frontend** | `aegisc2-cop-frontend` | `3000` | `http://localhost:3000` — 2D/3D Tactical COP UI |
| **C2 Core API** | `aegisc2-c2-core` | `8080` | `http://localhost:8080/api/v1` (REST), `/swagger-ui.html` (OpenAPI), `ws://localhost:8080/ws/cop` (STOMP) |
| **Apache Flink UI** | `aegisc2-flink-jm` | `8081` | `http://localhost:8081` — Live streaming topology, watermarks & checkpoints |
| **Apache Spark UI** | `aegisc2-spark-master` | `8082` | `http://localhost:8082` — Batch archival jobs & cluster status |
| **Kafka UI (Dev)** | `aegisc2-kafka-ui` | `8085` | `http://localhost:8085` — Topic inspection (`telemetry.raw.*`, `alerts.*`, `dlq.*`) |
| **Apache Kafka** | `aegisc2-kafka` | `29092` | Host bootstrap server (`kafka:9092` on internal Docker network) |
| **PostgreSQL + PostGIS** | `aegisc2-postgis` | `5432` | Spatial database (`db: aegisc2`) with RLS policies |
| **Redis** | `aegisc2-redis` | `6379` | Hot track cache & active alerts store |
| **MinIO S3 / Console** | `aegisc2-minio` | `9000` / `9001` | S3 API (`9000`) & Web Console (`http://localhost:9001`) |

### 3. Demo User Roles & STANAG Clearance Matrix

For local demonstration and automated V-Model verification, `POST /api/v1/auth/token` issues signed JWTs bound to the following STANAG 4774 clearance profiles:

| Username | Password (Dev Only) | Clearance Level | Spring Security Role | COP & API Capabilities |
| :--- | :--- | :--- | :--- | :--- |
| `observer_unclass` | `Unclass!2026` | `UNCLASSIFIED` | `ROLE_OPERATOR_UNCLASSIFIED` | Views only `UNCLASSIFIED` civil ADS-B/AIS tracks and public airspace boundaries. Read-only. |
| `analyst_conf` | `Confid!2026` | `NATO_CONFIDENTIAL` | `ROLE_ANALYST_CONFIDENTIAL` | Views `UNCLASSIFIED`, `NATO_RESTRICTED`, and `NATO_CONFIDENTIAL` tracks and alerts; can acknowledge alerts up to `NATO_CONFIDENTIAL`. |
| `commander_secret` | `Secret!2026` | `NATO_SECRET` | `ROLE_COMMANDER_SECRET` | Full operational visibility up to `NATO_SECRET`; creates/modifies restricted geofence polygons; inspects immutable `security_audit_logs`. |

### 4. Tear Down
```bash
docker-compose down -v
```

---

## Documentation Index

| Document | Audience | Contents |
| :--- | :--- | :--- |
| **[PROJECT.md](./PROJECT.md)** | Architects, Maintainers, AI Agents | Project constitution, monorepo structure, AI agent engineering guardrails, Phase 1–5 roadmap & exit gates. |
| **[ARCHITECTURE.md](./ARCHITECTURE.md)** | Systems Engineers, Backend/Data Engineers | C4 diagrams (C1–C3), Kafka/Flink data topology, STANAG 4774/4778 envelope & RLS rules, PostGIS DDL, MinIO Iceberg layout, REST & STOMP API contracts. |
| **[V_MODEL_TEST_PLAN.md](./V_MODEL_TEST_PLAN.md)** | QA Engineers, Systems Verification Leads | Functional & non-functional requirements (`SYS-REQ-01`..`10`), Requirements Traceability Matrix (RTM), and detailed test cases (`TC-01`..`12`). |

---

## License

This project is an unclassified defense systems engineering reference architecture built for educational and portfolio demonstration purposes. No real operational military data or classified algorithms are included.
