# ADR-001: Phase 1 Monorepo Skeleton, KRaft Backbone & Defense-in-Depth RLS Baseline

- **Status:** Accepted
- **Date:** 2026-12-16
- **Phase:** Phase 1 — Infrastructure & Telemetry Simulator

## Context
`aegisc2-telemetry` requires a reproducible single-host Docker Compose environment matching the exact port map, Kafka topic topology, PostGIS Row-Level Security (RLS) schema, and MinIO Lakehouse layout defined in `ARCHITECTURE.md`.

## Decision
1. **Single-Source Docker Compose:** The canonical Compose stack resides at `infra/docker/docker-compose.yml`, and root `docker-compose.yml` uses Compose v2.20+ `include` to expose identical orchestration from the repository root without duplicating service definitions.
2. **Non-Superuser Application DB Role:** PostgreSQL initializes two roles: `aegisc2_admin` (owner/migrations) and `aegisc2_app` (runtime `c2-core` role). Because PostgreSQL superusers bypass RLS even with `FORCE ROW LEVEL SECURITY`, `c2-core` connects strictly as `aegisc2_app`, which is subject to all STANAG 4774 RLS policies and has `UPDATE`/`DELETE` revoked on `security_audit_logs`.
3. **Deterministic Topic Provisioning:** A dedicated one-shot `kafka-init` container executes `infra/docker/kafka/create-topics.sh` against the KRaft broker to guarantee exact partition counts (`12/12/12/6/6/1`), `lz4` compression, retention windows, and compaction on `control.geofence.updates`.

## Consequences
- Both `docker compose up -d` and `docker compose -f infra/docker/docker-compose.yml up -d` start identical stacks.
- Database-level RLS and append-only audit guarantees are testable from Day 1 via SQL and Testcontainers.
