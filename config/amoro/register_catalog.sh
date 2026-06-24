#!/bin/sh
# Phase 6 — Register the lakehouse Iceberg REST catalog inside Amoro and
# enable self-optimizing (compaction) for it.
#
# Safe to re-run: the catalog registration and resource group persist in
# Amoro's metastore (mounted at /tmp/amoro), but the LocalOptimizerContainer
# process does NOT survive `docker restart amoro` — re-run this script after
# any restart/recreate of the amoro container to re-attach the optimizer.
#   ./config/amoro/register_catalog.sh
#
# Background:
# - The lakehouse uses Nessie (org.apache.iceberg.nessie.NessieCatalog) as
#   its primary catalog for spark-iceberg. Amoro 0.8.1-incubating does not
#   ship the nessie-client jars, and adding them pulls in further transitive
#   dependencies (e.g. org.projectnessie.error.NessieError) that are not
#   bundled either. Rather than vendor a growing set of jars, Amoro is
#   pointed at the existing `iceberg-rest` (apache/iceberg-rest-fixture,
#   port 8181) catalog service instead, using the built-in
#   org.apache.iceberg.rest.RESTCatalog implementation.
# - Practical effect: tables created via the `demo` Spark catalog (REST,
#   s3://warehouse/) are visible to and optimized by Amoro. Tables created
#   via the `nessie` Spark catalog are NOT visible to Amoro. This is a known
#   limitation, documented in NOTED.

AMORO_URL="http://localhost:1630"
AUTH="admin:admin"

echo "Creating optimizer resource group 'default' (ignore 'already existed' errors) ..."
curl -s -u "$AUTH" -X POST "$AMORO_URL/api/ams/v1/optimize/resourceGroups" \
  -H "Content-Type: application/json" \
  -d '{"name":"default","container":"localContainer","properties":{"memory":"1024"}}' && echo

echo "Registering iceberg_rest_lake catalog (ignore 'already existed' errors) ..."
curl -s -u "$AUTH" -X POST "$AMORO_URL/api/ams/v1/catalogs" \
  -H "Content-Type: application/json" \
  -d '{
    "name": "iceberg_rest_lake",
    "type": "custom",
    "tableFormatList": ["ICEBERG"],
    "optimizerGroup": "default",
    "properties": {
      "catalog-impl": "org.apache.iceberg.rest.RESTCatalog",
      "uri": "http://iceberg-rest:8181",
      "warehouse": "s3://warehouse/",
      "io-impl": "org.apache.iceberg.aws.s3.S3FileIO"
    },
    "storageConfig": {
      "storage.type": "S3",
      "storage.s3.region": "us-east-1",
      "storage.s3.endpoint": "http://minio:9000"
    },
    "authConfig": {
      "auth.type": "ak/sk",
      "auth.ak_sk.access_key": "admin",
      "auth.ak_sk.secret_key": "password"
    },
    "tableProperties": {}
  }' && echo

echo "Scaling out an optimizer for 'default' (run after every amoro restart) ..."
curl -s -u "$AUTH" -X POST "$AMORO_URL/api/ams/v1/optimize/optimizerGroups/default/optimizers" \
  -H "Content-Type: application/json" \
  -d '{"parallelism": 1}' && echo

echo "Done. Tables created under the 'demo' Spark catalog (REST/iceberg-rest)"
echo "will now be auto-discovered and compacted by Amoro."
