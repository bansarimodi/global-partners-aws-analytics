
import sys, json
from datetime import datetime, timezone
import boto3
from delta.tables import DeltaTable
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F, Window

args = getResolvedOptions(sys.argv, ["JOB_NAME"])
glue = GlueContext(SparkContext.getOrCreate())
spark = glue.spark_session
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.conf.set("spark.sql.ansi.enabled", "false")
spark.conf.set("spark.sql.shuffle.partitions", "24")
job = Job(glue)
job.init(args["JOB_NAME"], args)
ROOT = "s3://global-partners-dea-analytics"
checks = []
BUCKET = "global-partners-dea-analytics"
s3 = boto3.client("s3", region_name="us-east-1")

def marker(key):
    return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())

bronze = marker("bronze-control/latest_completed.json")
BATCH = bronze["batch_id"]
if bronze["status"] != "SUCCEEDED":
    raise ValueError("Bronze has not completed successfully.")


def read(name):
    df = spark.read.parquet(f"{ROOT}/bronze/{name}")
    df = df.toDF(*[c.lower() for c in df.columns]).drop("ingestion_timestamp", "_record_key", "_row_hash")
    if df.count() != bronze["tables"][name]["source_rows"]:
        raise ValueError(f"Bronze count mismatch: {name}")
    return df

def save(df, name, layer="silver"):
    df.write.mode("overwrite").parquet(f"{ROOT}/{layer}/{name}")

def check(name, value):
    checks.append((name, int(value)))
    print(f"DQ {name}: {value}")

def clean_str(c):
    return F.when(F.length(F.trim(F.col(c).cast("string"))) > 0, F.trim(F.col(c).cast("string")))

# Merge the cleaned order-line snapshot into a persistent Delta table.
# The Parquet export below remains compatible with the existing Gold job.
def merge_order_items(df):
    delta_path = f"{ROOT}/silver/delta/fact_order_items"
    keys = ["order_id", "lineitem_id"]

    # Hash business fields only, excluding ingestion metadata.
    original_columns = df.columns
    source = df.withColumn(
        "row_hash",
        F.sha2(
            F.to_json(
                F.struct(*[F.col(c) for c in sorted(original_columns)]),
                {"ignoreNullFields": "false"}
            ),
            256
        )
    ).cache()
    source_count = source.count()

    allow_deletes = False
    if "--ALLOW_SOURCE_DELETES" in sys.argv:
        allow_deletes = getResolvedOptions(
            sys.argv, ["ALLOW_SOURCE_DELETES"]
        )["ALLOW_SOURCE_DELETES"].lower() == "true"

    if not DeltaTable.isDeltaTable(spark, delta_path):
        source.write.format("delta").mode("errorifexists").save(delta_path)
        check("delta_inserted_rows", source_count)
        check("delta_updated_rows", 0)
        check("delta_unchanged_rows", 0)
        check("delta_missing_source_rows", 0)
        check("delta_deleted_rows", 0)
    else:
        target = DeltaTable.forPath(spark, delta_path)
        existing = target.toDF().select(*keys, "row_hash")

        if existing.groupBy(*keys).count().filter("count > 1").limit(1).count():
            raise ValueError("Duplicate logical keys in existing Delta table.")

        # Compare snapshots before making any changes.
        missing_count = existing.join(source.select(*keys), keys, "left_anti").count()
        inserted = source.join(existing.select(*keys), keys, "left_anti").count()
        updated = (
            source.alias("s")
            .join(existing.alias("t"), keys, "inner")
            .filter(~F.col("s.row_hash").eqNullSafe(F.col("t.row_hash")))
            .count()
        )

        check("delta_missing_source_rows", missing_count)
        if missing_count and not allow_deletes:
            raise ValueError(
                f"{missing_count} previously valid lines absent in current snapshot. "
                "Verify complete source extraction and quarantine before enabling "
                "--ALLOW_SOURCE_DELETES true."
            )

        check("delta_inserted_rows", inserted)
        check("delta_updated_rows", updated)
        check("delta_unchanged_rows", source_count - inserted - updated)
        check("delta_deleted_rows", missing_count if allow_deletes else 0)

        if inserted or updated or missing_count:
            merge = (
                target.alias("t")
                .merge(
                    source.alias("s"),
                    "t.order_id = s.order_id AND t.lineitem_id = s.lineitem_id"
                )
                .whenMatchedUpdateAll(
                    condition="NOT (t.row_hash <=> s.row_hash)"
                )
                .whenNotMatchedInsertAll()
            )
            # Enable only after verifying a complete, authoritative snapshot.
            if allow_deletes:
                merge = merge.whenNotMatchedBySourceDelete()
            merge.execute()
        else:
            print("Delta: no new or changed records.")

    # Derive downstream facts from the merged table, not the raw snapshot.
    result = spark.read.format("delta").load(delta_path)
    if result.count() != source_count:
        raise ValueError("Delta row-count reconciliation failed.")
    if result.agg(F.sum("line_revenue")).first()[0] != source.agg(F.sum("line_revenue")).first()[0]:
        raise ValueError("Delta revenue reconciliation failed.")
    return result.select(*original_columns)


raw = read("order_items").cache()
check("source_order_item_rows", raw.count())
if not raw.limit(1).count():
    raise ValueError("Empty Bronze order_items.")
check("source_null_user_id", raw.filter("user_id is null").count())
check("source_null_lineitem_id", raw.filter("lineitem_id is null").count())
dev = raw.filter(F.col("app_name") == "Alltown Fresh - DEVELOPMENT")
check("development_rows", dev.count())
save(dev, "development_order_items", "quarantine")
items = raw.filter(~F.col("app_name").eqNullSafe(F.lit("Alltown Fresh - DEVELOPMENT")))
for c in ["order_id","lineitem_id","restaurant_id","user_id","item_name","item_category","app_name","currency"]:
    items = items.withColumn(c, clean_str(c))
items = (items.withColumn("order_timestamp", F.to_timestamp("creation_time_utc"))
         .withColumn("order_date", F.to_date("order_timestamp"))
         .withColumn("is_loyalty", F.lower(F.trim(F.col("is_loyalty").cast("string"))).cast("boolean"))
         .withColumn("item_price", F.col("item_price").cast("decimal(18,2)"))
         .withColumn("item_quantity", F.col("item_quantity").cast("int")))
bad = (F.col("order_id").isNull() | F.col("lineitem_id").isNull() |
       F.col("restaurant_id").isNull() | F.col("order_date").isNull() |
       F.col("item_price").isNull() | F.col("item_quantity").isNull() |
       (F.col("item_quantity") <= 0) | (F.col("item_price") < 0) |
       ~F.col("currency").eqNullSafe(F.lit("USD")))
check("invalid_order_item_rows", items.filter(bad).count())
save(items.filter(bad), "invalid_order_items", "quarantine")
items = items.filter(~bad).drop("creation_time_utc")
n = items.count()
items = items.dropDuplicates()
check("duplicate_order_item_rows", n - items.count())
items = items.drop("printed_card_number")
if items.groupBy("order_id","lineitem_id").count().filter("count > 1").limit(1).count():
    raise ValueError("Conflicting duplicate order-line keys; investigate before publishing.")
items = (items.withColumn("product_id", F.sha2(F.to_json(F.struct("item_category","item_name")), 256))
         .withColumn("line_revenue", F.col("item_price"))
         .withColumn("effective_unit_price", F.round(F.col("item_price") / F.col("item_quantity"), 2))
         .withColumn("bulk_flag", (F.col("item_quantity") >= 50) | (F.col("item_price") >= 1000)))
items = items.cache()
check("valid_order_item_rows", items.count())
check("guest_order_item_rows", items.filter("user_id is null").count())
check("bulk_flag_rows", items.filter("bulk_flag").count())
check("missing_product_category_rows", items.filter("item_category is null").count())
check("missing_product_name_rows", items.filter("item_name is null").count())
check("unknown_loyalty_rows", items.filter("is_loyalty is null").count())
if items.limit(1).count() == 0:
    raise ValueError("No valid order items.")
keys = items.select("order_id","lineitem_id")
opts = read("order_item_options").cache()
check("source_option_rows", opts.count())
if not opts.limit(1).count():
    raise ValueError("Empty Bronze order_item_options.")
for c in ["order_id","lineitem_id","option_group_name","option_name"]:
    opts = opts.withColumn(c, clean_str(c))
opts = opts.withColumn("option_price", F.col("option_price").cast("decimal(18,2)")).withColumn("option_quantity", F.col("option_quantity").cast("int"))
option_bad = F.col("order_id").isNull() | F.col("lineitem_id").isNull() | F.col("option_price").isNull() | F.col("option_quantity").isNull() | (F.col("option_quantity") <= 0)
check("invalid_option_rows", opts.filter(option_bad).count())
save(opts.filter(option_bad), "invalid_options", "quarantine")
opts = opts.filter(~option_bad)
n = opts.count()
opts = opts.dropDuplicates()
check("exact_duplicate_option_rows", n - opts.count())
unmatched = opts.join(keys, ["order_id","lineitem_id"], "left_anti")
check("unmatched_or_excluded_option_rows", unmatched.count())
save(unmatched, "unmatched_options", "quarantine")
opts = (opts.join(keys, ["order_id","lineitem_id"], "inner")
        .withColumn("option_id", F.sha2(F.to_json(F.struct(*opts.columns)), 256))
        .withColumn("option_charge", F.col("option_price") * F.col("option_quantity"))).cache()
check("valid_option_rows", opts.count())
check("negative_option_price_rows", opts.filter("option_price < 0").count())
# Aggregate options before joining so the line revenue is never multiplied.
option_totals = opts.groupBy("order_id","lineitem_id").agg(
    F.sum("option_charge").alias("option_charge"),
    F.max((F.col("option_price") < 0).cast("int")).alias("has_discount"),
    F.max((F.col("option_price") > 0).cast("int")).alias("has_paid_option"))
items = (items.join(option_totals, ["order_id","lineitem_id"], "left")
         .fillna(0, ["option_charge","has_discount","has_paid_option"])).cache()
# Consistent order identifiers and order-level attributes are necessary for the order grain.
bad_orders = items.groupBy("order_id").agg(F.countDistinct(F.struct("user_id","restaurant_id","order_timestamp","is_loyalty","app_name","currency")).alias("versions")).filter("versions > 1")
if bad_orders.limit(1).count():
    raise ValueError("Inconsistent order-level attributes; investigate before publishing.")
items = merge_order_items(items).cache()
orders = items.groupBy("order_id").agg(
    F.first("user_id").alias("user_id"), F.first("restaurant_id").alias("restaurant_id"),
    F.first("app_name").alias("app_name"), F.first("order_timestamp").alias("order_timestamp"),
    F.first("order_date").alias("order_date"), F.first("is_loyalty").alias("is_loyalty"),
    F.sum("line_revenue").alias("order_revenue"), F.sum("item_quantity").alias("total_quantity"),
    F.count("*").alias("line_count"), F.sum("option_charge").alias("option_charge"),
    F.max("has_discount").alias("has_discount"), F.max("has_paid_option").alias("has_paid_option")).cache()
check("valid_orders", orders.count())
check("guest_orders", orders.filter("user_id is null").count())
check("orders_with_discount", orders.filter("has_discount = 1").count())
check("orders_with_paid_options", orders.filter("has_paid_option = 1").count())
if items.agg(F.sum("line_revenue")).first()[0] != orders.agg(F.sum("order_revenue")).first()[0]:
    raise ValueError("Line-to-order revenue reconciliation failed.")
print("DQ total_order_revenue:", orders.agg(F.sum("order_revenue")).first()[0])
check("identified_customers", orders.select("user_id").filter("user_id is not null").distinct().count())
latest = Window.partitionBy("user_id").orderBy(F.desc("order_timestamp"), F.desc("order_id"))
customers = (orders.filter("user_id is not null").withColumn("rn", F.row_number().over(latest)).filter("rn = 1")
             .select("user_id", F.col("is_loyalty").alias("latest_loyalty"), F.col("order_date").alias("latest_order_date")))
products = items.select("product_id","item_category","item_name").distinct()
restaurants = items.select("restaurant_id").distinct()
dates_raw = read("date_dim")
check("source_calendar_rows", dates_raw.count())
holidays = (dates_raw.withColumn("date_key", F.when(F.col("date_key").cast("string").rlike(r"^\d{2}-\d{2}-\d{4}$"), F.to_date(F.col("date_key").cast("string"), "dd-MM-yyyy")).otherwise(F.to_date(F.col("date_key"))))
            .select("date_key", F.col("is_holiday").cast("boolean").alias("is_holiday"), "holiday_name")
            .filter("date_key is not null").dropDuplicates(["date_key"]))
check("valid_source_calendar_dates", holidays.count())
if holidays.count() != dates_raw.count():
    raise ValueError("Source calendar contains invalid or duplicate dates.")
bounds = orders.agg(F.min("order_date").alias("lo"),F.max("order_date").alias("hi"))
calendar = (bounds.select(F.explode(F.sequence("lo","hi")).alias("date_key"))
            .withColumn("year", F.year("date_key")).withColumn("month",F.month("date_key"))
            .withColumn("week_start",F.to_date(F.date_trunc("week","date_key")))
            .withColumn("month_name", F.date_format("date_key", "MMMM"))
            .withColumn("quarter", F.quarter("date_key"))
            .withColumn("week", F.weekofyear("date_key"))
            .withColumn("day_of_week",F.date_format("date_key","EEEE"))
            .withColumn("is_weekend",F.dayofweek("date_key").isin(1,7))
            .join(holidays,"date_key","left")
            .withColumn("holiday_known",F.col("is_holiday").isNotNull()))
check("calendar_days", calendar.count())
check("calendar_days_with_known_holiday_status", calendar.filter("holiday_known").count())
def merge_derived(df, name, keys):
    # Derived tables may legitimately lose rows when upstream records change.
    # Use a stable hash of the logical key, plus a separate content hash.
    path = f"{ROOT}/silver/delta/{name}"
    source = df.withColumn("_key", F.sha2(F.to_json(F.struct(*keys),
                              {"ignoreNullFields": "false"}), 256))
    source = source.withColumn("_hash", F.sha2(F.to_json(
        F.struct(*[F.col(c) for c in sorted(df.columns)]),
        {"ignoreNullFields": "false"}), 256)).cache()
    if source.groupBy("_key").count().filter("count > 1").limit(1).count():
        raise ValueError(f"Duplicate Silver key: {name}")
    if not DeltaTable.isDeltaTable(spark, path):
        source.write.format("delta").mode("errorifexists").save(path)
    else:
        (DeltaTable.forPath(spark, path).alias("t")
         .merge(source.alias("s"), "t._key = s._key")
         .whenMatchedUpdateAll(condition="t._hash <> s._hash")
         .whenNotMatchedInsertAll()
         .whenNotMatchedBySourceDelete().execute())
    result = spark.read.format("delta").load(path)
    if result.count() != source.count() or source.select("_key", "_hash").exceptAll(
            result.select("_key", "_hash")).limit(1).count():
        raise ValueError(f"Silver reconciliation failed: {name}")
    source.unpersist()
    return result.select(*df.columns)

derived_keys = {
    "fact_order_item_options": ["option_id"],
    "fact_orders": ["order_id"],
    "dim_customer": ["user_id"],
    "dim_product": ["product_id"],
    "dim_restaurant": ["restaurant_id"],
    "dim_date": ["date_key"]
}
for name, df in {"fact_order_items":items,"fact_order_item_options":opts,"fact_orders":orders,
                 "dim_customer":customers,"dim_product":products,"dim_restaurant":restaurants,"dim_date":calendar}.items():
    if name in derived_keys:
        df = merge_derived(df, name, derived_keys[name])
    save(df,name)
save(spark.createDataFrame(checks,"check_name string, record_count long"),"data_quality_summary")

if marker("bronze-control/latest_completed.json")["batch_id"] != BATCH:
    raise ValueError("Bronze batch changed while Silver was running.")
job.commit()
completed = {"batch_id": BATCH, "status": "SUCCEEDED",
             "completed_at": datetime.now(timezone.utc).isoformat()}
for key in [f"silver-control/batches/{BATCH}.json", "silver-control/latest_completed.json"]:
    s3.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(completed).encode())
print(f"Silver batch completed: {BATCH}")
