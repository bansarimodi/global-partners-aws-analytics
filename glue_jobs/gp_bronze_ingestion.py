
import sys
import uuid
import json
from datetime import datetime, timezone

import boto3
from delta.tables import DeltaTable
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F
from pyspark.sql.window import Window

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
glue = GlueContext(SparkContext.getOrCreate())
spark = glue.spark_session
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.shuffle.partitions", "24")
job = Job(glue)
job.init(args["JOB_NAME"], args)

BUCKET = "global-partners-dea-analytics"
ROOT = f"s3://{BUCKET}"
CONNECTION = "global-partners-sqlserver-connection"
BATCH = uuid.uuid4().hex
BATCH_DATE = datetime.now(timezone.utc).date().isoformat()

# Original supplied file counts: initial safety baseline.
TABLES = {
    "order_items": (["order_id", "lineitem_id"], 203519),
    "order_item_options": ([], 193017),
    "date_dim": (["date_key"], 365)
}

allow_deletes = False
if "--ALLOW_SOURCE_DELETES" in sys.argv:
    allow_deletes = getResolvedOptions(
        sys.argv, ["ALLOW_SOURCE_DELETES"]
    )["ALLOW_SOURCE_DELETES"].lower() == "true"

s3 = boto3.client("s3", region_name="us-east-1")
snapshots = {}
summary = {}

# 1. Capture and preserve all three source snapshots before merging.
for table, (keys, baseline) in TABLES.items():
    frame = glue.create_dynamic_frame.from_options(
        connection_type="sqlserver",
        connection_options={
            "useConnectionProperties": "true",
            "connectionName": CONNECTION,
            "dbtable": f"dbo.{table}"
        },
        transformation_ctx=f"read_{table}"
    )
    raw = frame.toDF()
    raw = raw.toDF(*[c.lower() for c in raw.columns]).cache()
    count = raw.count()
    if count == 0:
        raise ValueError(f"Empty source snapshot: {table}")
    if count < baseline and not allow_deletes:
        raise ValueError(f"{table}: {count} rows, below original baseline {baseline}")

    snapshot = f"bronze-snapshots/date={BATCH_DATE}/batch={BATCH}/{table}"
    raw.coalesce(2).write.mode("errorifexists").parquet(f"{ROOT}/{snapshot}")
    raw.unpersist()
    snapshots[table] = snapshot
    summary[table] = {"source_rows": count, "snapshot": snapshot}
    print(f"Captured {table}: {count} rows")

# 2. Generate stable logical keys and hashes, including duplicate occurrences.
for table, (keys, _) in TABLES.items():
    raw = spark.read.parquet(f"{ROOT}/{snapshots[table]}")
    raw_columns = raw.columns
    business_columns = [c for c in raw_columns if c != "source_row_id"]
    source_count = summary[table]["source_rows"]

    if raw.count() != source_count:
        raise ValueError(f"Snapshot count changed: {table}")

    raw = raw.withColumn(
        "_row_hash",
        F.sha2(F.to_json(F.struct(*[F.col(c) for c in sorted(business_columns)]),
                        {"ignoreNullFields": "false"}), 256)
    )

    if "source_row_id" in raw_columns:
        # If a technical ID is later added, use it as the source identity.
        base_key = F.when(
            F.col("source_row_id").isNotNull(),
            F.concat(F.lit("id:"), F.col("source_row_id").cast("string"))
        ).otherwise(F.concat(F.lit("row:"), F.col("_row_hash")))
    elif keys:
        valid = F.lit(True)
        for key in keys:
            valid = valid & F.col(key).isNotNull() & (
                F.length(F.trim(F.col(key).cast("string"))) > 0
            )
        base_key = F.when(
            valid, F.concat(F.lit("key:"), F.sha2(F.to_json(F.struct(*keys)), 256))
        ).otherwise(F.concat(F.lit("row:"), F.col("_row_hash")))
    else:
        # Options have no stable ID. Treat the source as a multiset of rows.
        # A changed option is an old-row removal and a new-row insertion.
        base_key = F.concat(F.lit("row:"), F.col("_row_hash"))

    duplicate_window = Window.partitionBy("_base_key").orderBy("_row_hash")
    source = (
        raw.withColumn("_base_key", base_key)
        .withColumn("_occurrence", F.row_number().over(duplicate_window))
        .withColumn("_record_key", F.concat_ws(":", "_base_key", "_occurrence"))
        .drop("_base_key", "_occurrence")
        .withColumn("ingestion_timestamp", F.current_timestamp())
    ).cache()

    delta_path = f"{ROOT}/bronze/delta/{table}"

    # 3. MERGE only inserts, updates, and rows missing from a verified snapshot.
    if not DeltaTable.isDeltaTable(spark, delta_path):
        source.write.format("delta").mode("errorifexists").save(delta_path)
        inserted, updated, removed = source_count, 0, 0
    else:
        target = DeltaTable.forPath(spark, delta_path)
        old = target.toDF().select("_record_key", "_row_hash")
        previous_count = old.count()
        if source_count < previous_count and not allow_deletes:
            raise ValueError(f"{table}: source count dropped {previous_count} -> {source_count}. "
                             "Verify complete source before allowing deletions.")

        inserted = source.join(old.select("_record_key"), "_record_key", "left_anti").count()
        updated = source.alias("s").join(old.alias("t"), "_record_key").filter(
            ~F.col("s._row_hash").eqNullSafe(F.col("t._row_hash"))
        ).count()
        removed = old.join(source.select("_record_key"), "_record_key", "left_anti").count()

        if inserted or updated or removed:
            (target.alias("t").merge(
                source.alias("s"), "t._record_key = s._record_key"
            ).whenMatchedUpdateAll(
                condition="NOT (t._row_hash <=> s._row_hash)"
            ).whenNotMatchedInsertAll()
             .whenNotMatchedBySourceDelete().execute())

    # 4. Validate current Delta state and publish existing Silver input contract.
    current = spark.read.format("delta").load(delta_path)
    if current.count() != source_count:
        raise ValueError(f"Bronze count mismatch: {table}")
    if (source.select("_record_key", "_row_hash")
        .exceptAll(current.select("_record_key", "_row_hash")).limit(1).count()):
        raise ValueError(f"Bronze content mismatch: {table}")

    current.select(*business_columns, "ingestion_timestamp").coalesce(2).write.mode(
        "overwrite"
    ).parquet(f"{ROOT}/bronze/{table}")

    summary[table].update({
        "inserted": inserted, "updated": updated, "removed": removed,
        "unchanged": source_count - inserted - updated
    })
    print(f"Bronze MERGE {table}: {summary[table]}")
    source.unpersist()

# 5. Publish the Bronze completion marker only after all three outputs succeed.
# This is a Bronze batch marker, not the final pipeline success watermark.
marker = {"batch_id": BATCH, "status": "SUCCEEDED", "tables": summary,
          "completed_at": datetime.now(timezone.utc).isoformat()}
s3.put_object(Bucket=BUCKET, Key=f"bronze-control/batches/{BATCH}.json",
              Body=json.dumps(marker).encode("utf-8"))
s3.put_object(Bucket=BUCKET, Key="bronze-control/latest_completed.json",
              Body=json.dumps(marker).encode("utf-8"))
print(f"Bronze batch completed: {BATCH}")
job.commit()
