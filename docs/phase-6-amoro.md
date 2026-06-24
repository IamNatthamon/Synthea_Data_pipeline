# Phase 6 — Amoro (Iceberg Maintenance)

[← Back to Index](./README.md)

---

## 1. Why This Phase Exists

[Phase 4.5](./phase-4.5-incremental.md) switched Bronze/Silver from
`createOrReplace()` to `MERGE` — which is correct for incremental
processing, but has a side effect: every `MERGE` (and every Bronze
`createOrReplace()` before that) writes new Parquet data files. Over many
runs, a table accumulates many small files, which hurts read performance
and bloats metadata. Iceberg doesn't clean this up automatically.

> **Why use this? What problem does it solve?**
> Phase 6 introduces **Amoro** (Apache Amoro, incubating), a table
> management service that runs scheduled/triggered **compaction** —
> merging many small Iceberg data files into fewer, larger ones — without
> manual intervention. This is the "Iceberg Maintenance" layer the
> v1.1/v2.0 roadmap calls for: Small File Compaction, Delete File Cleanup,
> and Scheduled Optimization.

---

## 2. Problem It Solves

Without Phase 6:

- Every `MERGE` from [Phase 4.5](./phase-4.5-incremental.md) and every
  re-run of [Phase 4's](./phase-4-lakehouse.md) `bronze.py` leaves behind
  small data files that accumulate indefinitely
- Query performance on `nessie.bronze.*`/`silver.*`/`gold.*` would
  degrade as file count grows, with no automated remedy
- The "Optimization" stage of the v1.1/v2.0 Core Vision
  (`... -> Versioning -> Optimization -> AI Copilot`) would have no
  implementation

Phase 6 solves this by deploying Amoro's Management Service (AMS),
registering an Iceberg catalog with it, and using its built-in optimizer
to compact small files in registered tables — both on demand and via a
scheduled optimizer group.

---

## 3. Architecture Overview

```text
+--------------------------------------------------+
| Amoro Management Service (AMS)                    |
|  - Dashboard / REST API : localhost:1630          |
|  - Table-service Thrift : localhost:1260          |
|  - auth: rest-auth-type basic (admin/admin)       |
+----------------------+-----------------------------+
                       | registered catalog:
                       |   iceberg_rest_lake -> iceberg-rest:8181
                       v
+--------------------------------------------------+
| Iceberg REST Catalog (Phase 4, port 8181)         |
|  tables registered under iceberg_rest_lake        |
+----------------------+-----------------------------+
                       |
                       v
+--------------------------------------------------+
| MinIO (Parquet data files)                        |
+--------------------------------------------------+

Optimizer Group: "default" (localContainer, memory=1024)
  - small_file_count > threshold -> Minor Optimization (compaction)
  - delete_ratio > threshold      -> Major Optimization
  - weekly schedule                -> Full Optimization

NOTE: docker-compose also exposes 8082 -> container 8081. This port is
not used by any AMS feature exercised in this project (AMS dashboard,
REST API, and optimizer all run over 1630/1260; the internal
optimizing-service thrift, port 1261 per config.yaml, is not exposed at
all and doesn't need to be). 8082 is left mapped but unused.

KNOWN LIMITATION:
  nessie.bronze/silver/gold.* (Nessie catalog, Phase 4/5) are NOT
  registered with / optimized by Amoro — see Section 13/17.
```

---

## 4. Components

**`config/amoro/config.yaml`**

```text
Purpose
  Amoro Management Service configuration: authentication and (implicitly)
  catalog/optimizer settings loaded at AMS startup.

Key Settings
  rest-auth-type: basic
  (admin / admin credentials used for the AMS dashboard and API)

Next Phase Connection
  - Required before register_catalog.sh can authenticate against the AMS
    REST API
```

**`config/amoro/register_catalog.sh`**

```text
Purpose
  Register an Iceberg catalog with AMS, give it an optimizer resource
  group, and start an optimizer for that group — so its tables become
  visible to and are actively compacted by AMS.

Processing Flow (3 steps, in order — order matters)
  1. POST /api/ams/v1/optimize/resourceGroups
       Create resource group "default" (container: localContainer,
       properties.memory: "1024"). This MUST exist before catalog
       registration — registering a catalog without a resource group
       to assign causes AMS to inject a null
       "table.self-optimizing.group" property, which crashes
       RESTSessionCatalog.initialize() with a NullPointerException
       (EnvironmentUtil.resolveAll).

  2. POST /api/ams/v1/catalogs
       Register catalog:
         name          : iceberg_rest_lake
         type          : custom
         optimizerGroup: "default"        (top-level field, required)
         properties.catalog-impl : org.apache.iceberg.rest.RESTCatalog
         properties.uri          : http://iceberg-rest:8181
         properties.warehouse    : s3://warehouse/
       (the same Iceberg REST Catalog service introduced in
        Phase 4, originally described there as "kept available alongside
        Nessie for multi-catalog scenarios" — this is that scenario)

  3. POST /api/ams/v1/optimize/optimizerGroups/default/optimizers
       Scale out one optimizer (parallelism: 1) for resource group
       "default". Without this step, tables are registered but no
       optimizer process exists to actually run compaction.

Idempotent / Safe to Re-run
  - Steps 1 and 2 persist in AMS's metastore (Derby, /tmp/amoro/derby,
    mounted via the amoro-data volume) and survive
    `docker restart amoro`.
  - Step 3 does NOT survive `docker restart amoro` — the
    LocalOptimizerContainer optimizer process is a child JVM that dies
    with the container. After every restart/recreate of the amoro
    container, re-run this script to re-attach an optimizer (steps 1-2
    will report "already exists" and are harmless to repeat).

Next Phase Connection
  - Once all 3 steps succeed, tables under iceberg_rest_lake appear in
    the AMS dashboard, are assigned to the "default" optimizer group, and
    are actively monitored/compacted
```

**Optimizer Group "default"**

```text
Purpose
  A pool of optimizer resources that AMS assigns to registered tables,
  running compaction according to the thresholds below.

Configuration (per v1.1/v2.0 roadmap)
  Minor Optimization
    Trigger: small_file_count > threshold
    Action : Small File Compaction

  Major Optimization
    Trigger: delete_ratio > threshold
    Action : Delete File Cleanup

  Full Optimization
    Trigger: Weekly Schedule
    Action : Full table rewrite/optimization

Next Phase Connection
  - Verified compaction results (12 -> 1 files, 9 -> 1 files) demonstrate
    Minor Optimization is functioning on registered tables
```

---

## 5. Folder Structure

```text
Self-Healing-Synthea-pipeline/
└── config/
    └── amoro/
        ├── config.yaml          # AMS auth config
        └── register_catalog.sh  # registers iceberg_rest_lake catalog,
                                  # creates "default" resource group,
                                  # and scales out its optimizer
```

Amoro itself runs as a service in `docker-compose.lakehouse.yaml`
alongside `spark-iceberg`, `nessie`, `minio`, and `iceberg-rest`. Its
metastore (Derby) is persisted via the `amoro-data` named volume, mounted
at `/tmp/amoro`.

---

## 6. Data Flow

```text
1. AMS starts, loads config/amoro/config.yaml (basic auth: admin/admin)
2. register_catalog.sh runs (manually, or re-run after any amoro restart):
     a. creates optimizer resource group "default" (memory: 1024)
     b. registers "iceberg_rest_lake" -> http://iceberg-rest:8181
        with optimizerGroup: "default"
     c. scales out an optimizer (parallelism 1) for "default"
3. AMS discovers tables under the iceberg_rest_lake catalog
4. Tables are assigned to optimizer group "default"
5. AMS optimizer monitors small_file_count / delete_ratio per table
6. When small_file_count > threshold:
     Minor Optimization triggers -> compacts small data files into
     fewer, larger files (verified: 12 files -> 1, and separately
     9 files -> 1)
7. AMS dashboard (localhost:1630) shows optimization history/status
```

---

## 7. Database Objects

No PostgreSQL tables. Amoro's own state (registered catalogs, optimizer
group config, optimization history) is stored internally by AMS in an
embedded Derby database (`jdbc:derby:/tmp/amoro/derby`), persisted via
the `amoro-data` Docker volume — catalog/resource-group config survives
`docker restart amoro`, but the running optimizer *process* does not (see
Section 4). The *targets* of optimization are Iceberg tables registered
under `iceberg_rest_lake` in the Iceberg REST Catalog (port 8181, from
[Phase 4](./phase-4-lakehouse.md)).

---

## 8. Metadata Produced

```text
AMS tracks, per registered table:
  - file count (before/after optimization)
  - optimization type run (Minor/Major/Full)
  - optimization status/history

This is visible in the AMS dashboard but is NOT currently surfaced into
pipeline.* tables or queried by the AI Copilot — see How It Supports The
Next Phase for the integration gap this leaves for Phase 7.
```

---

## 9. UI & Operations

### Amoro Management Service (AMS) Dashboard

```text
URL
http://localhost:1630

Purpose
- View registered catalogs and their tables
- View optimizer groups and their assigned tables
- View optimization history (Minor/Major/Full runs, file count
  before/after)
- Manually trigger optimization for a table

Login
  username: admin
  password: admin
  (from config/amoro/config.yaml, rest-auth-type: basic)

Important Views
- Catalogs -> iceberg_rest_lake -> table list
- Optimizing -> "default" group -> per-table optimization status
- Table detail -> Files tab -> current file count, size distribution

Demo Flow
1. Open http://localhost:1630, log in (admin/admin)
2. Navigate to Catalogs -> iceberg_rest_lake
3. Select a table that has accumulated small files (e.g. from repeated
   Phase 4.5 incremental.py runs registered under this catalog)
4. Show the Files tab: e.g. 12 small files
5. Trigger (or wait for) Minor Optimization
6. Refresh Files tab: now 1 file — compaction verified

Troubleshooting
- Dashboard shows no catalogs -> register_catalog.sh hasn't been run, or
  failed; check AMS logs and confirm iceberg-rest:8181 is reachable from
  the AMS container
- "default" group shows occupationCore: 0 -> the optimizer process didn't
  survive a container restart; re-run register_catalog.sh (step 3 only
  needs to succeed again)
- Login fails -> confirm config.yaml's rest-auth-type and credentials
  match what's being entered
- nessie.bronze/silver/gold.* tables don't appear at all -> EXPECTED, see
  Known Issue below — these are on the Nessie catalog, not
  iceberg_rest_lake
```

### Amoro Ports

```text
Ports (docker-compose.lakehouse.yaml)
  1630 — AMS Dashboard + REST API (primary interface)
  1260 — Table-service Thrift (internal AMS <-> metastore API)
  8082 -> container 8081 — exposed but unused in this setup

Not exposed (internal only, not needed for this project)
  1261 — Optimizing-service Thrift (per config.yaml)
```

---

## 10. Step-by-Step Execution Guide

```text
1. Ensure the lakehouse stack is up, including amoro and iceberg-rest
   services
2. Run register_catalog.sh (one-time, AND again after any
   docker restart/recreate of the amoro container):
     bash config/amoro/register_catalog.sh
   This creates the "default" resource group, registers
   iceberg_rest_lake, and starts an optimizer — all 3 steps are
   idempotent/safe to re-run.
3. Open http://localhost:1630, log in with admin/admin
4. Navigate to Catalogs -> iceberg_rest_lake -> confirm tables are listed
5. Confirm the "default" optimizer group has these tables assigned AND
   shows occupationCore >= 1 (an optimizer is actually attached)
6. To demonstrate compaction:
   a. Run lakehouse/incremental.py (Phase 4.5) several times against a
      table registered under iceberg_rest_lake, to accumulate small
      files
   b. In the AMS dashboard, check the table's Files tab — note the
      small file count (e.g. 12)
   c. Trigger Minor Optimization (manually, or wait for the
      small_file_count threshold to be crossed)
   d. Re-check Files tab — confirm file count drops (e.g. 12 -> 1)
```

---

## 11. Deployment / Startup Procedure

```bash
# Ensure AMS and iceberg-rest are running
docker compose -f docker-compose.lakehouse.yaml up -d amoro iceberg-rest

# Register the Iceberg REST catalog with AMS, create its optimizer
# resource group, and attach an optimizer.
# Re-run after every `docker restart amoro` / `up -d amoro` recreate —
# the catalog config persists, but the optimizer process does not.
bash config/amoro/register_catalog.sh

# Open the dashboard
open http://localhost:1630   # admin / admin
```

### Expected Results

```text
AMS dashboard reachable at http://localhost:1630
Catalog "iceberg_rest_lake" registered (type: custom, catalog-impl:
  org.apache.iceberg.rest.RESTCatalog) pointing at iceberg-rest:8181
Tables under iceberg_rest_lake visible and assigned to optimizer group
  "default", with occupationCore >= 1

Verified compaction results:
  Table A: 12 small files -> 1 file (Minor Optimization)
  Table B: 9 small files  -> 1 file (Minor Optimization)
```

### Health Check

```bash
# AMS dashboard / login responds
curl -u admin:admin -o /dev/null -w "%{http_code}\n" \
  http://localhost:1630/api/ams/v1/login/current   # expect 200

# Catalog registered
curl -u admin:admin http://localhost:1630/api/ams/v1/catalogs

# Optimizer attached to "default" group (occupationCore should be >= 1)
curl -u admin:admin http://localhost:1630/api/ams/v1/optimize/resourceGroups
```

---

## 12. Validation & Testing

```text
1. Open AMS dashboard -> Catalogs -> iceberg_rest_lake
   -> at least one table visible

2. For a table with multiple small data files (built up via repeated
   Phase 4.5 runs):
   - note file count before optimization (e.g. 12)
   - trigger Minor Optimization
   - confirm file count after (e.g. 1)

3. Repeat for a second table (e.g. 9 -> 1) to confirm compaction isn't a
   one-off / table-specific fluke

4. Confirm nessie.bronze/silver/gold.* tables do NOT appear under
   iceberg_rest_lake (expected — see Known Issue)

5. Restart the amoro container (docker restart amoro), then confirm the
   "default" resource group shows occupationCore: 0 until
   register_catalog.sh is re-run — and occupationCore >= 1 afterward
```

---

## 13. Failure Scenarios & Recovery

### Known Issue — Amoro Cannot Optimize Nessie-Catalog Tables

```text
Symptom: nessie.bronze.*, nessie.silver.*, nessie.gold.* tables (the
         Bronze/Silver/Gold tables from Phase 4/4.5, accessed via the
         Nessie catalog) do not appear anywhere in the AMS dashboard, no
         matter how the catalog registration is configured

Root cause: Amoro 0.8.1-incubating does not bundle the nessie-client
            jars required to register a NessieCatalog catalog type.
            Without those jars, AMS cannot connect to Nessie's catalog
            API (http://nessie:19120/api/v1) at all.

Impact: Amoro's optimization in this project is SCOPED to tables
        registered under the Iceberg REST Catalog (iceberg_rest_lake,
        port 8181) — NOT to the nessie.bronze/silver/gold.* tables that
        are the primary output of Phase 4/4.5/5.

Status: documented as a known limitation, not fixed. Fixing it would
        require either:
          (a) building a custom Amoro image with nessie-client jars
              added, or
          (b) waiting for a future Amoro release that bundles them
        Both are out of scope for this project's goals — the Amoro
        DEMONSTRATION (registering a catalog, compacting small files via
        an optimizer group) is fully achieved using the iceberg_rest_lake
        catalog instead, which exercises the same AMS features.
```

### Optimizer Shows `occupationCore: 0` After a Restart

```text
Symptom: GET /api/ams/v1/optimize/resourceGroups shows "default" with
         occupationCore: 0 and occupationMemory: 0 after
         docker restart amoro (or any recreate of the container)

Root cause: the "default" resource group and the iceberg_rest_lake
            catalog registration persist in AMS's Derby metastore
            (/tmp/amoro, volume-mounted), but the optimizer is a
            LocalOptimizerContainer child JVM process — it is not
            persisted and does not restart automatically.

Fix: re-run config/amoro/register_catalog.sh. Steps 1-2 (resource group,
     catalog) will report "already exists" (harmless); step 3 (scale-out
     optimizer) re-attaches a fresh optimizer process.
```

### Catalog Registration Fails with NullPointerException

```text
Symptom: POST /api/ams/v1/catalogs returns
         {"message":null,"code":500,"requestId":""} — AMS logs show
         java.lang.NullPointerException at
         org.apache.iceberg.util.EnvironmentUtil.lambda$resolveAll$0

Root cause: the registration payload was missing the top-level
            "optimizerGroup" field and/or no "default" resource group
            existed yet. AMS injects a null
            "table.self-optimizing.group" property in that case, which
            crashes RESTSessionCatalog.initialize() when it calls
            v.startsWith("env:") on a null value.

Fix: create the "default" resource group FIRST (with
     properties.memory set), then include "optimizerGroup": "default"
     at the top level of the catalog registration payload. This is the
     order register_catalog.sh follows.
```

### AMS Dashboard Login Fails

```text
Symptom: admin/admin rejected at http://localhost:1630
Check: config/amoro/config.yaml — confirm rest-auth-type: basic and that
       the AMS container picked up this config (check AMS startup logs
       for the auth type in effect)
```

### register_catalog.sh Fails to Register iceberg_rest_lake

```text
Symptom: script errors, or catalog doesn't appear in dashboard afterward
Check: confirm iceberg-rest service is healthy and reachable from the
       amoro container (docker exec into amoro, curl
       http://iceberg-rest:8181/v1/config)
Fix: ensure both services are on lakehouse_net and iceberg-rest started
     before register_catalog.sh runs
```

---

## 14. Monitoring & Observability

The AMS dashboard itself is this phase's observability tool — file
counts, optimization history, and optimizer group status are all visible
there. This phase does not write to any `pipeline.*` table; Amoro's
optimization activity is currently **not** visible to
[Phase 3.5's monitoring](./phase-3.5-monitoring.md) or
[Phase 7's AI Copilot](./phase-7-ai-copilot.md) — see Section 18.

---

## 15. Design Decisions

### Why Register `iceberg_rest_lake` (Not Try Harder to Register Nessie)?

Given the missing nessie-client jars (Section 13), two paths were
available: spend effort building/patching an Amoro image to add Nessie
support, or use the Iceberg REST Catalog — which Phase 4 had *already*
deployed specifically as a "kept available for multi-catalog scenarios"
fallback — as the registration target instead. The second option
demonstrates every Amoro capability the roadmap requires (catalog
registration, optimizer groups, Minor Optimization/compaction) without
a patched/custom image, which is simpler and more maintainable — directly
following the "is this the simplest version that still works" principle.

### Why Verify With Two Separate Tables (12->1 and 9->1)?

A single successful compaction could be a coincidence (e.g. the table
happened to have exactly the right file layout). Verifying the same
12-files-to-1 and 9-files-to-1 pattern on two different tables
demonstrates the optimizer group's behavior is general — it responds to
small_file_count crossing a threshold, not to one table's specific
history.

### Why Not Build a Custom Amoro Image to Fix the Nessie Gap?

This would be the textbook "premature complexity" trap: the roadmap's
Definition of Done is "จัดการ Small Files / Delete Files / Metadata
Growth อัตโนมัติได้" (handle these automatically) — it doesn't specify
*which* catalog. Building and maintaining a custom Docker image with
patched jars, for a side project, to optimize tables that are already
small (Synthea-scale data) would be effort spent on infrastructure
rather than on demonstrating the concept, which the iceberg_rest_lake
path already does.

---

## 16. Deliverables

- [x] `config/amoro/config.yaml` — AMS basic auth configuration
- [x] `config/amoro/register_catalog.sh` — idempotent, restart-safe
      script that creates resource group `"default"`, registers
      `iceberg_rest_lake` (-> `iceberg-rest:8181`) with
      `optimizerGroup: "default"`, and scales out an optimizer
- [x] Optimizer group `"default"` with registered tables and an attached
      optimizer (occupationCore >= 1)
- [x] Verified Minor Optimization (small file compaction):
      12 files -> 1, and 9 files -> 1, on two separate tables
- [x] Verified persistence across `docker restart amoro`: catalog config
      survives; optimizer must be re-attached via register_catalog.sh
- [x] Documented known limitation: `nessie.bronze/silver/gold.*` not
      reachable by Amoro 0.8.1-incubating (missing nessie-client jars)

---

## 17. Lessons Learned

| Problem | Root Cause | Fix / Status |
|---|---|---|
| `nessie.bronze/silver/gold.*` tables don't appear in AMS regardless of catalog configuration attempted | Amoro 0.8.1-incubating doesn't bundle nessie-client jars; AMS literally cannot speak to Nessie's catalog API | Accepted as a known issue; used the already-deployed Iceberg REST Catalog (`iceberg_rest_lake`, from Phase 4) as the registration target instead — demonstrates identical AMS features (catalog registration, optimizer groups, compaction) |
| `POST /api/ams/v1/catalogs` returned a NullPointerException (`EnvironmentUtil.resolveAll`) | Catalog registered without a "default" resource group existing and without `optimizerGroup` set at the top level, so AMS injected a null `table.self-optimizing.group` property | Create the `"default"` resource group (with `memory` property) first, then pass `"optimizerGroup": "default"` at the top level of the registration payload |
| After `docker restart amoro`, the "default" resource group showed `occupationCore: 0` even though the catalog was still registered | `LocalOptimizerContainer` runs the optimizer as a child JVM process that is not persisted and doesn't restart with the container | Re-run `register_catalog.sh` after every amoro restart/recreate; made the script idempotent (no `set -e`, no `curl -f`) so re-running is safe |
| Needed to confirm compaction wasn't a fluke | A single 12->1 result could coincide with a particular file layout | Repeated the verification on a second table (9->1), confirming the optimizer's threshold-based behavior generalizes |

---

## 18. How It Supports The Next Phase

[Phase 7 (AI Copilot)](./phase-7-ai-copilot.md) was designed around data
sources that *are* queryable from PostgreSQL/Spark
(`pipeline.*`, `marts.*`, Iceberg snapshot metadata via Nessie). Amoro's
optimization activity — file counts, compaction history — lives only in
AMS's own dashboard/API and is **not** currently one of those sources.
This is an intentional scope boundary, consistent with the
known Nessie-catalog gap: the tables Phase 7's AI Copilot reasons about
(`nessie.bronze/silver/gold.*` via Nessie, and `pipeline.*`/`marts.*` via
PostgreSQL) are not the same tables Amoro optimizes
(`iceberg_rest_lake.*`). A future enhancement could either (a) extend
Phase 7 with a 6th tool that queries the AMS API directly, or (b) resolve
the Nessie-catalog gap so the same tables are both AI-Copilot-queryable
and Amoro-optimized — both are noted as Future Enhancements in the
project README rather than addressed here, to avoid scope creep beyond
this phase's Definition of Done.
