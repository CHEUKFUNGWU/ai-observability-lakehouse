# Apache Gravitino Integration Plan

## 1. Motivation

The project currently manages metadata through a code-level approach: `warehouse_contract.py` defines table schemas as Python dataclasses, and each engine (Flink, Spark, Doris) registers its own catalog independently. This works but has limitations:

- No unified catalog across engines — Flink, Spark and Doris each maintain separate table registrations
- No REST API for metadata discovery or programmatic access
- No built-in audit trail for schema changes
- No centralized UI to browse tables, schemas and lineage

Apache Gravitino (v1.2.1) is a federated metadata lake that supports Paimon, Doris, Flink and Spark natively. Integrating it gives us a single metadata control plane without changing the storage layer or SQL pipelines.

## 2. Architecture Change

### Before

```text
Flink ──→ Paimon FilesystemCatalog (direct)
Spark ──→ Paimon SparkCatalog (direct)
Doris ──→ Paimon (filesystem mount) + local Doris DDL
```

### After

```text
Flink ──→ Gravitino ──→ Paimon FilesystemCatalog
Spark ──→ Gravitino ──→ Paimon FilesystemCatalog
Doris  ──→ Gravitino ──→ Doris JDBC
                ↑
         Gravitino Server
         REST API :8090
         Web UI   :8090
```

All engines resolve table metadata through Gravitino. The underlying Paimon warehouse files remain unchanged. `warehouse_contract.py` continues to serve as the schema-as-code layer for DDL generation and data quality validation.

## 3. Version Compatibility Matrix

| Component | Current Version | Gravitino Tested Version | Compatible |
|-----------|----------------|--------------------------|------------|
| Apache Paimon | 1.2.0 | 1.2.0 | Yes |
| Apache Flink | 1.20.1 | 1.18 / 1.19 / 1.20 | Yes |
| Apache Spark | 3.5 | 3.5 | Yes |
| Apache Doris | 2.1.11 | 1.2.x+ | Yes |
| Java | 17 | 17+ | Yes |

## 4. Implementation Steps

### 4.1 Add Gravitino Server to Docker Compose

Add the following service to `docker-compose.yml`:

```yaml
gravitino:
  image: apache/gravitino:1.2.1
  container_name: ai-observability-gravitino
  ports:
    - "8090:8090"
  environment:
    GRAVITINO_MEM: "-Xms512m -Xmx512m -XX:MaxMetaspaceSize=256m"
  volumes:
    - paimon_warehouse:/workspace/data/paimon
    - ./config/gravitino/gravitino.conf:/opt/gravitino/conf/gravitino.conf:ro
  depends_on:
    - postgres
```

Add `gravitino` to the dependency list of `flink-jobmanager` and `flink-taskmanager` so catalog resolution is available before Flink SQL jobs start.

### 4.2 Create Gravitino Init Script

Create `scripts/init_gravitino.sh` to register the metalake and catalogs via REST API on first startup:

```bash
#!/usr/bin/env bash
set -euo pipefail

GRAVITINO_URL="${GRAVITINO_URL:-http://localhost:8090}"
METALAKE="ai_observability"

# Wait for Gravitino server to be ready
for i in $(seq 1 30); do
  if curl -sf "${GRAVITINO_URL}/api/version" > /dev/null 2>&1; then
    break
  fi
  echo "Waiting for Gravitino server... (${i}/30)"
  sleep 2
done

# Create metalake
curl -sf -X POST "${GRAVITINO_URL}/api/metalakes" \
  -H "Content-Type: application/json" \
  -d "{
    \"name\": \"${METALAKE}\",
    \"comment\": \"AI Observability Lakehouse metadata\"
  }" || echo "Metalake already exists"

# Register Paimon catalog
curl -sf -X POST "${GRAVITINO_URL}/api/metalakes/${METALAKE}/catalogs" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "paimon_lake",
    "type": "RELATIONAL",
    "provider": "lakehouse-paimon",
    "comment": "Paimon stream-batch lakehouse tables (ODS/DWD/DWS/DIM/ADS)",
    "properties": {
      "catalog-backend": "filesystem",
      "warehouse": "file:///workspace/data/paimon"
    }
  }' || echo "Paimon catalog already exists"

# Register Doris catalog
curl -sf -X POST "${GRAVITINO_URL}/api/metalakes/${METALAKE}/catalogs" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "doris_serving",
    "type": "RELATIONAL",
    "provider": "jdbc-doris",
    "comment": "Doris OLAP serving layer",
    "properties": {
      "jdbc-url": "jdbc:mysql://doris-fe:9030",
      "jdbc-driver": "com.mysql.jdbc.Driver",
      "jdbc-user": "root",
      "jdbc-password": ""
    }
  }' || echo "Doris catalog already exists"

echo "Gravitino initialization complete."
```

### 4.3 Add Gravitino Flink Connector JAR

Update `docker/flink/Dockerfile` to download the Gravitino Flink connector:

```dockerfile
ARG GRAVITINO_VERSION=1.2.1

RUN curl -fSL \
  "https://repo.maven.apache.org/maven2/org/apache/gravitino/gravitino-flink-connector-runtime-1.20_2.12/${GRAVITINO_VERSION}/gravitino-flink-connector-runtime-1.20_2.12-${GRAVITINO_VERSION}.jar" \
  -o "/opt/flink/lib/gravitino-flink-connector-runtime-1.20_2.12-${GRAVITINO_VERSION}.jar"
```

This JAR sits alongside the existing Paimon Flink connector. Both are required — Gravitino delegates to the Paimon connector internally.

### 4.4 Update Flink Catalog SQL

Change `flink/sql/00_catalogs.sql` to register through Gravitino instead of direct Paimon:

```sql
-- Before: direct Paimon FilesystemCatalog
-- CREATE CATALOG paimon_lake WITH (
--     'type' = 'paimon',
--     'warehouse' = 'file:///workspace/data/paimon'
-- );

-- After: Gravitino-managed Paimon catalog
CREATE CATALOG paimon_lake WITH (
    'type' = 'gravitino',
    'gravitino.metalake' = 'ai_observability',
    'gravitino.uri' = 'http://gravitino:8090'
);

CREATE DATABASE IF NOT EXISTS paimon_lake.ods;
CREATE DATABASE IF NOT EXISTS paimon_lake.dwd;
CREATE DATABASE IF NOT EXISTS paimon_lake.dws;
CREATE DATABASE IF NOT EXISTS paimon_lake.dim;
CREATE DATABASE IF NOT EXISTS paimon_lake.ads;

USE CATALOG default_catalog;
USE default_database;
```

All downstream SQL files (03_dwd, 04_dws, 20_build, 30_build) reference tables as `paimon_lake.dwd.xxx` — these paths remain unchanged.

### 4.5 Update Spark Catalog Configuration

Change `scripts/spark_utils.py` to use the Gravitino Spark connector:

```python
def build_paimon_spark_session(app_name: str, warehouse: str | None = None) -> SparkSession:
    os.environ.pop("SPARK_HOME", None)
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    active_session = SparkSession.getActiveSession()
    if active_session is not None:
        active_session.stop()
    SparkSession._instantiatedSession = None
    SparkSession._activeSession = None

    active_context = SparkContext._active_spark_context
    if active_context is not None:
        active_context.stop()
    SparkContext._active_spark_context = None
    SparkContext._gateway = None
    SparkContext._jvm = None

    gravitino_uri = os.environ.get("GRAVITINO_URI", "http://localhost:8090")
    gravitino_metalake = os.environ.get("GRAVITINO_METALAKE", "ai_observability")
    paimon_package = os.environ.get(
        "PAIMON_SPARK_PACKAGE", "org.apache.paimon:paimon-spark-3.5:1.2.0"
    )
    gravitino_package = os.environ.get(
        "GRAVITINO_SPARK_PACKAGE",
        "org.apache.gravitino:gravitino-spark-connector-runtime-3.5_2.12:1.2.1",
    )

    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.jars.packages", f"{paimon_package},{gravitino_package}")
        .config("spark.jars.excludes", "org.slf4j:slf4j-api")
        .config("spark.sql.gravitino.uri", gravitino_uri)
        .config("spark.sql.gravitino.metalake", gravitino_metalake)
        .config("spark.sql.gravitino.enablePaimonSupport", "true")
        .config(
            "spark.sql.catalog.paimon_lake",
            "org.apache.gravitino.spark.connector.GravitinoCatalog",
        )
        .config(
            "spark.sql.extensions",
            "org.apache.paimon.spark.extensions.PaimonSparkSessionExtensions",
        )
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .getOrCreate()
    )
```

Key change: the catalog class switches from `org.apache.paimon.spark.SparkCatalog` to `org.apache.gravitino.spark.connector.GravitinoCatalog`. The `warehouse` parameter is no longer needed at the Spark level — Gravitino resolves it from its catalog registration.

### 4.6 Update Makefile

Add Gravitino targets to the `Makefile`:

```makefile
gravitino-up:
	docker compose up -d gravitino
	@echo "Waiting for Gravitino to start..."
	@sleep 5
	bash scripts/init_gravitino.sh

gravitino-status:
	curl -sf http://localhost:8090/api/version | python3 -m json.tool

gravitino-catalogs:
	curl -sf http://localhost:8090/api/metalakes/ai_observability/catalogs | python3 -m json.tool
```

### 4.7 Backward Compatibility

To support running without Gravitino (e.g. CI or lightweight local dev), keep the direct Paimon path available:

- `spark_utils.py`: check for `GRAVITINO_URI` env var. If unset, fall back to the current direct `SparkCatalog` configuration.
- `flink/sql/`: maintain `00_catalogs.sql` (Gravitino) and `00_catalogs_standalone.sql` (direct Paimon) side by side. Select via a Makefile variable.

## 5. Verification Plan

### 5.1 Gravitino Server Health

```bash
curl -sf http://localhost:8090/api/version
# Expected: {"version":"1.2.1", ...}
```

### 5.2 Catalog Registration

```bash
curl -sf http://localhost:8090/api/metalakes/ai_observability/catalogs
# Expected: paimon_lake and doris_serving listed
```

### 5.3 Flink Pipeline

```bash
make flink-submit
# All streaming jobs should start without catalog resolution errors.
# Verify via Flink Web UI at http://localhost:8081
```

### 5.4 Spark Backfill

```bash
uv run python -m scripts.spark_paimon_backfill --count 100 --seed 42
# Should complete with the same row counts as before.
```

### 5.5 Test Suite

```bash
uv run pytest
# All existing tests should pass. Spark session tests may need
# GRAVITINO_URI unset to use the direct fallback path.
```

### 5.6 Gravitino Web UI

Open `http://localhost:8090` and verify:

- Metalake `ai_observability` is visible
- Paimon catalog shows `ods`, `dwd`, `dws`, `dim`, `ads` schemas
- Tables within each schema are listed with correct column definitions
- Doris catalog shows the `ai_observability` database and serving tables

## 6. Capabilities Gained

| Capability | Before | After |
|------------|--------|-------|
| Table discovery | Each engine sees its own catalog | Gravitino Web UI + REST API for all tables |
| Cross-engine consistency | `warehouse_contract.py` code guarantee | Code guarantee + runtime unified catalog |
| Doris metadata | Standalone DDL | Registered in the same metalake |
| Table tagging | None | Gravitino Tag API |
| Schema audit trail | `pipeline_runs.jsonl` | Gravitino Event Listener |
| REST metadata API | None | Full CRUD on metalakes, catalogs, schemas, tables |
| Programmatic access | Read Paimon files directly | Python / Java / REST client SDKs |

## 7. Known Limitations

1. **Paimon backend**: Gravitino Flink connector currently only supports `filesystem` backend for Paimon. This matches our current setup. If we later move to JDBC or HMS backend for Paimon, verify Gravitino Flink compatibility first.
2. **Flink DML restrictions**: `TRUNCATE TABLE`, `UPDATE`, `DELETE`, `CALL` are not supported through the Gravitino Flink connector. Our pipelines use only `INSERT INTO` and `INSERT OVERWRITE`, so this is not a concern.
3. **Spark row-level operations**: `MERGE INTO`, `DELETE`, `UPDATE` are not supported for Paimon tables via Gravitino Spark connector. Our Spark jobs use `writeTo().overwritePartitions()`, which is supported.
4. **Partition operations**: Only identity partitions are supported. Our tables use `PARTITIONED BY (date)`, which qualifies.
5. **Gravitino server availability**: Flink and Spark depend on Gravitino at catalog resolution time. If Gravitino is down, new Flink SQL jobs cannot start and new Spark sessions cannot initialize. Running jobs are not affected — Paimon reads/writes go directly to the filesystem after catalog resolution.

## 8. Future Enhancements

Once Gravitino is integrated, these become straightforward follow-ups:

- **Access control**: Gravitino supports RBAC via its authorization framework. Add read-only roles for dashboard consumers and write roles for pipeline service accounts.
- **Tag-based governance**: Tag PII-containing tables (e.g. `dwd_ai_compliance_access_audit_di`) for automated policy enforcement.
- **Event listeners**: Hook Gravitino schema change events into the project's alerting system.
- **Catalog migration**: Move from `filesystem` to `jdbc` backend for Paimon metadata when multi-node deployment is needed. Gravitino abstracts this — engine configurations remain unchanged.
- **Model catalog**: Gravitino supports AI model metadata registration. Register DeepSeek model versions and pricing metadata alongside table metadata.
