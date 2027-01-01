import sys, json, uuid, time
from datetime import date, datetime, timezone
import boto3
from delta.tables import DeltaTable
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext
from pyspark.sql import functions as F, Window, types as T

args = getResolvedOptions(sys.argv, ["JOB_NAME","REDSHIFT_SECRET_ARN"])
as_of_arg = getResolvedOptions(sys.argv, ["AS_OF_DATE"])["AS_OF_DATE"] if "--AS_OF_DATE" in sys.argv else "AUTO"
glue = GlueContext(SparkContext.getOrCreate())
spark = glue.spark_session
spark.conf.set("spark.sql.session.timeZone","UTC")
spark.conf.set("spark.sql.shuffle.partitions","24")
spark.conf.set("spark.sql.parquet.outputTimestampType","TIMESTAMP_MICROS")
job = Job(glue)
job.init(args["JOB_NAME"],args)
BUCKET = "global-partners-dea-analytics"
ROOT = f"s3://{BUCKET}"
REGION = "us-east-1"
WORKGROUP = "global-partners-wg"
DATABASE = "dev"
s3 = boto3.client("s3",region_name=REGION)
rs = boto3.client("redshift-data",region_name=REGION)
run_id = uuid.uuid4().hex
def marker(key):
    return json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())

silver_marker = marker("silver-control/latest_completed.json")
BATCH = silver_marker["batch_id"]
if silver_marker["status"] != "SUCCEEDED" or marker("bronze-control/latest_completed.json")["batch_id"] != BATCH:
    raise ValueError("Silver is not aligned with the latest completed Bronze batch.")

def read(n):
    return spark.read.parquet(f"{ROOT}/silver/{n}")

core = {n:read(n) for n in ["fact_order_items","fact_order_item_options","fact_orders","dim_customer","dim_product","dim_restaurant","dim_date"]}
orders = core["fact_orders"].cache()
items = core["fact_order_items"].cache()
dq = read("data_quality_summary")
# Fail before publishing if the Silver tables do not reconcile with its final DQ output.
expected_counts = {r["check_name"]: r["record_count"] for r in dq.collect()}
for table, metric in [(items, "valid_order_item_rows"),
                      (orders, "valid_orders"),
                      (core["fact_order_item_options"], "valid_option_rows")]:
    if metric not in expected_counts or table.count() != expected_counts[metric]:
        raise ValueError(f"Silver row-count reconciliation failed: {metric}")
if items.agg(F.sum("line_revenue")).first()[0] != orders.agg(F.sum("order_revenue")).first()[0]:
    raise ValueError("Silver revenue reconciliation failed.")
latest = orders.agg(F.max("order_date")).first()[0]
if latest is None: raise ValueError("No orders.")
asof = latest if as_of_arg == "AUTO" else (datetime.now(timezone.utc).date() if as_of_arg == "TODAY" else date.fromisoformat(as_of_arg))
if asof < latest: raise ValueError("AS_OF_DATE cannot precede the latest order with this full-snapshot implementation.")
anchor = F.lit(asof).cast("date")
recent_start = F.date_sub(anchor,89)
prev_start = F.date_sub(anchor,179)
prev_end = F.date_sub(anchor,90)
c = orders.filter("user_id is not null").cache()
base = c.groupBy("user_id").agg(
    F.sum("order_revenue").alias("clv"), F.count("*").alias("lifetime_orders"),
    F.min("order_date").alias("first_order_date"), F.max("order_date").alias("last_order_date"),
    F.avg("order_revenue").alias("avg_order_value"),
    F.sum(F.when(F.col("order_date") >= recent_start,1).otherwise(0)).alias("frequency"),
    F.sum(F.when(F.col("order_date") >= recent_start,F.col("order_revenue")).otherwise(0)).alias("monetary"),
    F.sum(F.when(F.col("order_date").between(prev_start,prev_end),F.col("order_revenue")).otherwise(0)).alias("previous_spend"))
base = (base.withColumn("recency",F.datediff(anchor,"last_order_date"))
        .withColumn("as_of_date",anchor).cache())
tier = F.ntile(5).over(Window.orderBy(F.desc("clv"),"user_id"))
current = (base.withColumn("bucket",tier).withColumn("clv_tier",
           F.when(F.col("bucket")==1,"High").when(F.col("bucket")==5,"Low").otherwise("Medium"))
           .join(core["dim_customer"].select("user_id","latest_loyalty"),"user_id","left").drop("bucket"))
daily = c.groupBy("user_id","order_date").agg(F.sum("order_revenue").alias("daily_spend"),F.count("*").alias("daily_orders")).withColumnRenamed("order_date","snapshot_date")
spine = base.select("user_id",F.explode(F.sequence("first_order_date",anchor)).alias("snapshot_date"))
w = Window.partitionBy("user_id").orderBy("snapshot_date").rowsBetween(Window.unboundedPreceding,0)
history = (spine.join(daily,["user_id","snapshot_date"],"left").fillna(0,["daily_spend","daily_orders"])
           .withColumn("cumulative_clv",F.sum("daily_spend").over(w))
           .withColumn("cumulative_orders",F.sum("daily_orders").over(w)))
active = base.filter("frequency > 0")
q = active.agg(F.percentile_approx("frequency",0.75,10000),F.percentile_approx("monetary",0.75,10000)).first()
fq,mq = q[0] or 1, q[1] or 0
# Tie-aware relative RFM scores (1 = low, 5 = high); low recency days are better.
def score(col, descending=False):
    sort = F.desc(col) if descending else F.asc(col)
    return F.least(F.lit(5), (F.floor(F.percent_rank().over(Window.orderBy(sort))*5)+1).cast("int"))

rfm = (current.withColumn("r_score", score("recency", descending=True))
       .withColumn("f_score", F.when(F.col("frequency")==0,1).otherwise(score("frequency")))
       .withColumn("m_score", F.when(F.col("monetary")==0,1).otherwise(score("monetary")))
       .withColumn("rfm_score", F.concat(*[F.col(n).cast("string") for n in ["r_score","f_score","m_score"]]))
       .withColumn("segment", F.when((F.col("recency")<=30)&(F.col("lifetime_orders")==1),"New Customer")
       .when((F.col("recency")<=30)&(F.col("frequency")>=max(2,fq))&(F.col("monetary")>=mq),"VIP")
       .when((F.col("recency")>45)&(F.col("frequency")<=1),"Churn Risk").otherwise("Other"))
       .select("user_id","as_of_date","recency","frequency","monetary","r_score","f_score","m_score","rfm_score","segment","latest_loyalty"))
g = Window.partitionBy("user_id").orderBy("order_timestamp","order_id")
gaps = (c.withColumn("gap_days",F.datediff("order_date",F.lag("order_date").over(g)))
        .groupBy("user_id").agg(F.avg("gap_days").alias("avg_gap_days")))
churn = (base.join(gaps,"user_id","left").withColumn("at_risk",F.col("recency")>45)
         .withColumn("spend_change_pct",F.when(F.col("previous_spend")>0,
           F.round(100*(F.col("monetary")-F.col("previous_spend"))/F.col("previous_spend"),2)))
         .select("user_id","as_of_date","recency","avg_gap_days","monetary","previous_spend","spend_change_pct","at_risk"))
# Revenue adds across these grains; distinct orders are not additive across product categories.
def sales(period):
    col = F.col("order_date") if period=="daily" else F.to_date(F.date_trunc("week" if period=="weekly" else "month","order_date"))
    return (items.withColumn("period_start",col).groupBy("period_start","restaurant_id","item_category","app_name")
            .agg(F.sum("line_revenue").alias("revenue"),F.countDistinct("order_id").alias("orders"),
                 F.sum("item_quantity").alias("quantity")))
def total_sales(period):
    col = F.col("order_date") if period=="daily" else F.to_date(F.date_trunc("week" if period=="weekly" else "month","order_date"))
    return orders.withColumn("period_start",col).groupBy("period_start","restaurant_id","app_name").agg(
        F.sum("order_revenue").alias("revenue"),F.count("*").alias("orders"),F.avg("order_revenue").alias("avg_order_value"))
loyalty_orders = orders.groupBy("is_loyalty").agg(F.count("*").alias("orders"),F.sum("order_revenue").alias("revenue"),F.avg("order_revenue").alias("avg_order_value"))
# Transaction-status comparison: customers who change status may belong to both groups.
loyalty_by_customer = (c.groupBy("is_loyalty","user_id")
    .agg(F.count("*").alias("orders"), F.sum("order_revenue").alias("customer_spend")))
loyalty_transaction_customer = loyalty_by_customer.groupBy("is_loyalty").agg(
    F.count("*").alias("customers"), F.avg("customer_spend").alias("avg_spend_per_customer"),
    F.avg("orders").alias("avg_orders_per_customer"),
    F.avg(F.greatest(F.col("orders")-1,F.lit(0))).alias("avg_repeat_orders"),
    F.avg((F.col("orders")>1).cast("double")).alias("repeat_purchase_rate"))
loyalty = current.groupBy("latest_loyalty").agg(
    F.count("*").alias("customers"),F.sum("clv").alias("lifetime_revenue"),
    F.avg("clv").alias("avg_clv"),F.avg("lifetime_orders").alias("avg_orders"),
    F.avg("avg_order_value").alias("avg_customer_order_value"),
    F.avg(F.greatest(F.col("lifetime_orders")-1,F.lit(0))).alias("avg_repeat_orders"),
    F.avg((F.col("lifetime_orders")>1).cast("double")).alias("repeat_purchase_rate"))
loc = orders.groupBy("restaurant_id").agg(
    F.sum("order_revenue").alias("revenue"), F.count("*").alias("orders"),
    F.avg("order_revenue").alias("avg_order_value"),F.avg("total_quantity").alias("avg_order_quantity"),F.min("order_date").alias("first_order_date"),
    F.max("order_date").alias("last_order_date"),F.countDistinct("order_date").alias("active_days"))
repeat = (c.groupBy("restaurant_id","user_id").count().groupBy("restaurant_id")
          .agg(F.count("*").alias("identified_customers"),F.avg((F.col("count")>1).cast("double")).alias("repeat_customer_rate")))
loc = (loc.join(repeat,"restaurant_id","left")
       .withColumn("revenue_rank",F.dense_rank().over(Window.orderBy(F.desc("revenue"))))
       .withColumn("observed_days",F.datediff("last_order_date","first_order_date")+1)
       .withColumn("orders_per_day",F.col("orders")/F.col("observed_days"))
       .withColumn("orders_per_week",F.col("orders_per_day")*7))
price = items.groupBy("item_category","item_name").agg(F.count("*").alias("line_items"),
    F.sum("line_revenue").alias("revenue"),F.sum("item_quantity").alias("quantity"),
    F.sum("option_charge").alias("recorded_option_charges"),F.sum("has_paid_option").alias("paid_option_lines"))
price = price.withColumn("effective_avg_unit_price",F.when(F.col("quantity")>0,F.col("revenue")/F.col("quantity")))
discount = orders.groupBy("has_discount").agg(F.count("*").alias("orders"),F.sum("order_revenue").alias("revenue"),
    F.sum("option_charge").alias("recorded_option_charges"),F.sum("has_paid_option").alias("orders_with_paid_options"))
# Expose both cohorts, including zero observations, without inventing discounts.
discount = (spark.createDataFrame([(0,), (1,)], "has_discount int")
    .join(discount, "has_discount", "left")
    .fillna(0, ["orders", "revenue", "recorded_option_charges", "orders_with_paid_options"])
    .withColumn("has_observations", F.col("orders") > 0)
    .withColumn("gross_revenue", F.lit(None).cast("decimal(28,2)"))
    .withColumn("profit", F.lit(None).cast("decimal(28,2)")))
# No promo dates/cost fields: before/after, unadjusted gross and profit cannot be measured.
limitations = spark.createDataFrame([
    ("revenue", "Assumption: recorded item_price is extended line total; separate option charges are not added."),
    ("clv", "Observed cumulative historical revenue, not a forecast or profit-based LTV."),
    ("rfm", "Rolling 90 days; relative 1-5 rank scores. VIP recent <=30 days and high recent spend/frequency; new = first order within 30 days."),
    ("churn", "Inactivity strictly over 45 days; compare two consecutive 90-day windows; zero prior spend yields null percent change."),
    ("loyalty", "Latest observed status is used for mutually exclusive lifetime cohorts; transaction-status groups can overlap."),
    ("discount", "No negative option prices in supplied data. Zero discounted observations do not establish causal impact."),
    ("profit", "Cost, promotion dates and undiscounted reference prices unavailable; gross/net comparison, before/after and profit not measurable."),
    ("holiday", "Only supplied 2023 holiday flags are known; outside those dates status is unknown."),
    ("location", "Restaurant ID is the location key; repeat customer rate excludes guest orders."),
    ("bulk", "Large valid orders retained and flagged: quantity >=50 or recorded line price >=1000.")
], "metric string, interpretation string")
holiday = (orders.join(core["dim_date"].select("date_key","is_holiday","holiday_known"),orders.order_date==F.col("date_key"),"left")
           .filter("holiday_known").groupBy("is_holiday")
           .agg(F.sum("order_revenue").alias("revenue"),F.count("*").alias("orders")))
holiday_days = core["dim_date"].filter("holiday_known").groupBy("is_holiday").agg(F.count("*").alias("calendar_days"))
holiday = holiday.join(holiday_days,"is_holiday").withColumn("avg_daily_revenue",F.col("revenue")/F.col("calendar_days"))
analytics = {"customer_clv_daily":history,"customer_clv_current":current,"customer_rfm":rfm,"customer_churn":churn,
             "sales_daily":sales("daily"),"sales_weekly":sales("weekly"),"sales_monthly":sales("monthly"),
             "sales_order_daily":total_sales("daily"),"sales_order_weekly":total_sales("weekly"),"sales_order_monthly":total_sales("monthly"),
             "loyalty_performance":loyalty,"loyalty_orders":loyalty_orders,
             "loyalty_transaction_customer":loyalty_transaction_customer,"location_performance":loc,
             "pricing_analysis":price,"discount_summary":discount,"holiday_performance":holiday,
             "data_quality_summary":dq,"metric_definitions":limitations}
# Stage every output before publication; manifest excludes Spark metadata files.
def rs_type(dtype):
    if isinstance(dtype,T.StringType): return "VARCHAR(2048)"
    if isinstance(dtype,T.BooleanType): return "BOOLEAN"
    if isinstance(dtype,T.IntegerType): return "INTEGER"
    if isinstance(dtype,T.LongType): return "BIGINT"
    if isinstance(dtype,T.DoubleType): return "DOUBLE PRECISION"
    if isinstance(dtype,T.FloatType): return "REAL"
    if isinstance(dtype,T.DateType): return "DATE"
    if isinstance(dtype,T.TimestampType): return "TIMESTAMP"
    if isinstance(dtype,T.DecimalType): return f"DECIMAL({dtype.precision},{dtype.scale})"
    raise TypeError(f"Unsupported Redshift type: {dtype}")
def quoted(s): return '"' + s.replace('"','""') + '"'
def run_sql(sqls):
    req=dict(WorkgroupName=WORKGROUP,Database=DATABASE,SecretArn=args["REDSHIFT_SECRET_ARN"])
    # Data API batches accept at most 40 SQL statements.
    resp=rs.batch_execute_statement(**req,Sqls=sqls)
    sid=resp["Id"]
    print(f"Redshift statement ID: {sid}")
    while True:
        result=rs.describe_statement(Id=sid)
        status=result["Status"]
        if status=="FINISHED": return
        if status in ("FAILED","ABORTED"): raise RuntimeError(f"Redshift {sid}: {result.get('Error','failed')}")
        time.sleep(3)


# Logical keys for each fact, dimension, and business metric.
keys = {
    "fact_order_items": ["order_id", "lineitem_id"],
    "fact_order_item_options": ["option_id"],
    "fact_orders": ["order_id"],
    "dim_customer": ["user_id"],
    "dim_product": ["product_id"],
    "dim_restaurant": ["restaurant_id"],
    "dim_date": ["date_key"],
    "customer_clv_daily": ["user_id", "snapshot_date"],
    "customer_clv_current": ["user_id"],
    "customer_rfm": ["user_id"],
    "customer_churn": ["user_id"],
    "loyalty_performance": ["latest_loyalty"],
    "loyalty_orders": ["is_loyalty"],
    "loyalty_transaction_customer": ["is_loyalty"],
    "location_performance": ["restaurant_id"],
    "pricing_analysis": ["item_category", "item_name"],
    "discount_summary": ["has_discount"],
    "holiday_performance": ["is_holiday"],
    "data_quality_summary": ["check_name"],
    "metric_definitions": ["metric"]
}
for period in ["daily", "weekly", "monthly"]:
    keys[f"sales_{period}"] = ["period_start", "restaurant_id", "item_category", "app_name"]
    keys[f"sales_order_{period}"] = ["period_start", "restaurant_id", "app_name"]

# 1. Recompute metrics from complete Silver, then merge only changed Gold rows.
def merge_gold(name, df):
    path = f"{ROOT}/gold/delta/{name}"
    source = df.withColumn("_key", F.sha2(F.to_json(F.struct(*keys[name]),
                             {"ignoreNullFields": "false"}), 256))
    source = source.withColumn("_hash", F.sha2(F.to_json(
        F.struct(*[F.col(c) for c in sorted(df.columns)]),
        {"ignoreNullFields": "false"}), 256)).cache()
    n = source.count()
    if source.groupBy("_key").count().filter("count > 1").limit(1).count():
        raise ValueError(f"Duplicate Gold key: {name}")
    if not DeltaTable.isDeltaTable(spark, path):
        source.write.format("delta").mode("errorifexists").save(path)
    else:
        (DeltaTable.forPath(spark, path).alias("t")
         .merge(source.alias("s"), "t._key = s._key")
         .whenMatchedUpdateAll(condition="t._hash <> s._hash")
         .whenNotMatchedInsertAll()
         .whenNotMatchedBySourceDelete().execute())
    result = spark.read.format("delta").load(path)
    if result.count() != n or source.select("_key", "_hash").exceptAll(
            result.select("_key", "_hash")).limit(1).count():
        raise ValueError(f"Gold reconciliation failed: {name}")
    source.unpersist()
    print(f"Gold Delta complete: {name}, {n} rows")
    return result.select(*df.columns)

# 2. Stage a complete snapshot for each Redshift table. Compare to the actual
# warehouse state, rather than assuming the preceding Gold job succeeded.
# This costs a full staging read but supports reliable restarts.
run_sql(["CREATE SCHEMA IF NOT EXISTS core",
         "CREATE SCHEMA IF NOT EXISTS analytics",
         "CREATE SCHEMA IF NOT EXISTS gp_stage",
         "CREATE SCHEMA IF NOT EXISTS pipeline_control",
         """CREATE TABLE IF NOT EXISTS pipeline_control.publications
           (batch_id VARCHAR(64), run_id VARCHAR(64), as_of_date DATE, published_at TIMESTAMP)"""])

publish = []
cleanup = []
schemas = {"core": core, "analytics": analytics}

def match_keys(name, alias):
    nullable_strings = {"item_category", "item_name", "app_name"}
    nullable_booleans = {"is_loyalty", "latest_loyalty", "is_holiday"}
    conditions = []

    for k in keys[name]:
        left = f"{name}.{quoted(k)}"
        right = f"{alias}.{quoted(k)}"

        if k in nullable_booleans:
            conditions.append(
                f"COALESCE({left}, FALSE) = COALESCE({right}, FALSE)"
            )
            conditions.append(
                f"({left} IS NULL) = ({right} IS NULL)"
            )
        elif k in nullable_strings:
            conditions.append(
                f"COALESCE({left}, '') = COALESCE({right}, '')"
            )
            conditions.append(
                f"({left} IS NULL) = ({right} IS NULL)"
            )
        else:
            conditions.append(f"{left} = {right}")
    return " AND ".join(conditions)


for schema, tables in schemas.items():
    for name, df in tables.items():
        if schema == "analytics":
            df = merge_gold(name, df)

        # Keep warehouse schema compatible with the prior script.
        df = df.select(*[
            F.date_format(F.col(f.name), "yyyy-MM-dd HH:mm:ss.SSS").alias(f.name)
            if isinstance(f.dataType,T.TimestampType) else F.col(f.name)
            for f in df.schema.fields
        ])
        key = f"gold-staging/{run_id}/{schema}/{name}"
        (df if name == "customer_clv_daily" else df.coalesce(2)).write.mode(
            "errorifexists").parquet(f"{ROOT}/{key}/")
        entries = []
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=key+"/"):
            for obj in page.get("Contents", []):
                if obj["Key"].endswith(".parquet") and obj["Size"] > 0:
                    entries.append({"url": f"{ROOT}/{obj['Key']}", "mandatory": True,
                                    "meta": {"content_length": obj["Size"]}})
        if not entries:
            raise ValueError(f"No Parquet data files for {schema}.{name}")
        manifest = f"{key}/manifest.json"
        s3.put_object(Bucket=BUCKET, Key=manifest,
                      Body=json.dumps({"entries": entries}).encode())

        cols = ", ".join(f"{quoted(f.name)} {rs_type(f.dataType)}" for f in df.schema.fields)
        full = f"{schema}.{name}"
        stage = f"gp_stage.s_{run_id[:12]}_{name}"
        changes = f"gp_stage.c_{run_id[:12]}_{name}"
        names = ", ".join(quoted(c) for c in df.columns)
        run_sql([
            f"CREATE TABLE IF NOT EXISTS {full} ({cols})",
            f"CREATE TABLE {stage} ({cols})",
            f"COPY {stage} FROM '{ROOT}/{manifest}' IAM_ROLE default FORMAT AS PARQUET MANIFEST",
            # EXCEPT treats two NULL values as equal. No unchanged rows are staged for MERGE.
            f"CREATE TABLE {changes} AS SELECT {names} FROM {stage} EXCEPT SELECT {names} FROM {full}"
        ])

        # 3. Delete only disappeared keys, MERGE only new or modified rows.
        # The target table name is not aliased: Redshift MERGE permits source alias only.
        condition = match_keys(name, "s")
        assignments = ", ".join(f"{quoted(c)} = s.{quoted(c)}" for c in df.columns if c not in keys[name])
        if not assignments:
            assignments = f"{quoted(keys[name][0])} = s.{quoted(keys[name][0])}"
        values = ", ".join(f"s.{quoted(c)}" for c in df.columns)
        publish.extend([
            f"DELETE FROM {full} WHERE NOT EXISTS (SELECT 1 FROM {stage} s WHERE {condition})",
            f"MERGE INTO {full} USING {changes} AS s ON {condition} "
            f"WHEN MATCHED THEN UPDATE SET {assignments} "
            f"WHEN NOT MATCHED THEN INSERT ({names}) VALUES ({values})"
        ])
        publish.append(
            f"SELECT COUNT(*) INTO target_count FROM {full}; "
            f"SELECT COUNT(*) INTO stage_count FROM {stage}; "
            f"IF target_count <> stage_count THEN "
            f"RAISE EXCEPTION 'Redshift row-count mismatch: {full}'; END IF"
        )
        cleanup.extend([f"DROP TABLE {changes}", f"DROP TABLE {stage}"])
        print(f"Prepared Redshift changes: {full}")

# 4. Publish all Redshift tables in one atomic stored-procedure transaction.
# A stored procedure avoids the 40-statement limit on Data API batches.
if marker("silver-control/latest_completed.json")["batch_id"] != BATCH or marker("bronze-control/latest_completed.json")["batch_id"] != BATCH:
    raise ValueError("Upstream batch changed while Gold was running.")
publish.append(f"DELETE FROM pipeline_control.publications WHERE batch_id = '{BATCH}'")
publish.append(
    f"INSERT INTO pipeline_control.publications VALUES "
    f"('{BATCH}', '{run_id}', DATE '{asof}', GETDATE())"
)
procedure = "gp_stage.publish_global_partners"
body = ";\n".join(publish) + ";"
run_sql([f"CREATE OR REPLACE PROCEDURE {procedure}() AS $$ DECLARE target_count BIGINT; stage_count BIGINT; BEGIN \n{body}\nEND; $$ LANGUAGE plpgsql"])
run_sql([f"CALL {procedure}()"])

# 5. Gold watermark is written only after the warehouse transaction succeeds.
completed = {"batch_id": BATCH, "run_id": run_id, "status": "SUCCEEDED",
             "as_of_date": str(asof), "completed_at": datetime.now(timezone.utc).isoformat()}
for key in [f"gold-control/batches/{BATCH}.json", "gold-control/latest_completed.json"]:
    s3.put_object(Bucket=BUCKET, Key=key, Body=json.dumps(completed).encode())
# Cleanup is not part of the publication transaction. Failed stages remain for diagnosis.
try:
    run_sql([f"DROP PROCEDURE {procedure}()"])
    for i in range(0, len(cleanup), 40):
        run_sql(cleanup[i:i+40])
except Exception as e:
    print(f"Publication succeeded; staging cleanup warning: {e}")
print(f"Published batch {BATCH}, run {run_id}, as-of {asof}")
job.commit()
