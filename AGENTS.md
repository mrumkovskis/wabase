# AGENTS.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project Overview

Wabase is a **Scala web application framework** built on Apache Pekko HTTP that provides REST API infrastructure for JSON services backed by SQL databases. It is a **library** published to Maven Central, not a standalone application. Cross-compiled for Scala 2.12, 2.13, and 3.3.

## Build Commands

Requires **Java 11** (enforced at build time).

```bash
# Full CI suite (unit + integration tests, all Scala versions)
sbt -Dhsqldb.method_class_names="test.HsqldbCustomFunctions.*" clean update +compile +test:compile +test +it/test:compile +it/test +it_legacy/test:compile +it_legacy/test +versionPolicyCheck

# Compile only
sbt compile

# Run unit tests (current Scala version)
sbt test

# Run a single test class
sbt "testOnly org.wabase.CrudServiceSpecs"

# Run a specific test by name (use single quotes; FlatSpec test name includes the subject, e.g. "actions should rollback transaction")
sbt 'testOnly org.wabase.CrudServiceSpecs -- -t "<subject (value of behavior of)> should <test name here>"'

# Run integration tests
sbt "it/test"
sbt "it_legacy/test"

# Business scenarios in it: all, directory names ending with -pg, or the rest
sbt itPg
sbt itOther

# Run a single integration test
sbt "it/testOnly org.wabase.integration.SomeSpec"

# Select scenarios. it and it_legacy fork tests and copy business-scenarios.*
# into Test / javaOptions. Other -D flags are not copied.
# Quote a value when the shell would expand *.
sbt -Dbusiness-scenarios.test-only=auth "it/testOnly wabase.app.BusinessScenariosSpecs"
sbt -Dbusiness-scenarios.exclude='.*-pg' "it/test"

# Check binary compatibility
sbt versionPolicyCheck
```

`sbt "it/test"` runs every business scenario. `sbt itPg` runs directories whose names end with `-pg`, such as `date-time-types-pg`. `sbt itOther` skips those directories and sets `jdbc.cp.wabase_pg.disabled=true`. A pool with `disabled = true` is not opened, and startup logs a warning that the pool is disabled.

Test reports are written to `report/` (unit) and `wabase-it-report/` (integration).

## Architecture

### Trait-Based Composition

The framework is built entirely from **stackable Scala traits**. Applications compose their own class by mixing in the traits they need. The central composition point is `WabaseApp`, which aggregates:

- **`AppBase`** — Core CRUD actions (Get, List, Insert, Update, Delete, Save, Create, Count)
- **`AppQuerease`** (`AppQuerease.scala`, 101KB) — Translates action calls into TreSQL/Querease queries; the largest and most complex file
- **`AppMetadata`** (`AppMetadata.scala`, 87KB) — Route definitions, view metadata, field ordering, authorization rules parsed from YAML/YML definitions
- **`DbAccess`** — HikariCP connection pool management; thread-local TreSQL resources; supports multiple named pools
- **`WabaseAuthentication`** — Stateless session/JWT-based authentication
- **`Authorization`** — Role-based access control evaluated against metadata
- **`Marshalling`** — Pekko HTTP JSON marshalling/unmarshalling using spray-json
- **`Audit`** — Request/response audit trail recording to a dedicated DB pool
- **`I18n`** — Internationalization support

### Request Flow

```
HTTP Request
  → WabaseServer (Pekko HTTP binding, SSL)
  → WabaseService (route dispatcher)
  → WabaseAuthentication (session extraction)
  → Authorization (role check vs AppMetadata)
  → AppBase CRUD method
  → AppQuerease (builds TreSQL query)
  → DbAccess (executes via thread-local TreSQL resources)
  → Marshalling / ResultSerializer (streams JSON response)
```

### Test Projects

- `src/test/` — Unit tests (ScalaTest FlatSpec); uses HSQLDB in-memory
- `src/it/` — Integration tests; current/main IT suite
- `src/it_legacy/` — Integration tests for backward compatibility scenarios

The `hsqldb.method_class_names` system property must be set when running tests to register custom HSQLDB functions defined in `test.HsqldbCustomFunctions`.

### Configuration

Runtime configuration uses HOCON (`reference.conf` ships with the library; HikariCP pools are configured under `jdbc.cp`, one block per named pool).

The `audit-pool-name` config key points to a separate connection pool used exclusively for audit writes.
