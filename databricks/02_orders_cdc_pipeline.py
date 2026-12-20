# Databricks notebook source


# COMMAND ----------

from pyspark.sql import functions as F

# COMMAND ----------

dbutils.widgets.text("batch_id", "")
dbutils.widgets.text("batch_path", "")

batch_id = dbutils.widgets.get("batch_id")
batch_path = dbutils.widgets.get("batch_path")

if not batch_id or not batch_path:
    raise ValueError("CDC batch parameters are missing")

print("Batch ID:", batch_id)
print("Batch path:", batch_path)

# COMMAND ----------

from pyspark.sql import functions as F
from delta.tables import DeltaTable

base_path = "/Volumes/workspace/bronze/raw_orders/cdc/orders"

display(dbutils.fs.ls(base_path))

# COMMAND ----------

schema = """
    event_id LONG,
    order_id INT,
    operation STRING,
    old_data STRING,
    new_data STRING,
    changed_at STRING
"""

cdc_df = (
    spark.read
    .schema(schema)
    .option("multiLine", "true")
    .option("mode", "FAILFAST")
    .json(batch_path)
)

cdc_df = (
    cdc_df
    .withColumn(
        "changed_at",
        F.to_timestamp("changed_at")
    )
    .withColumn(
        "ingestion_timestamp",
        F.current_timestamp()
    )
)

# COMMAND ----------

invalid_events = cdc_df.filter(
    F.col("event_id").isNull() |
    F.col("order_id").isNull() |
    F.col("changed_at").isNull() |
    (~F.coalesce(
        F.col("operation").isin("INSERT", "UPDATE", "DELETE"),
        F.lit(False)
    ))
)

assert invalid_events.count() == 0, "Invalid CDC events detected"

cdc_df = cdc_df.dropDuplicates(["event_id"])

print("Unique CDC events:", cdc_df.count())

# COMMAND ----------

table_name = "workspace.bronze.order_change_events"

if not spark.catalog.tableExists(table_name):

    cdc_df.limit(0).write \
        .format("delta") \
        .saveAsTable(table_name)

# COMMAND ----------

bronze_table = DeltaTable.forName(
    spark,
    table_name
)

(
    bronze_table.alias("target")
    .merge(
        cdc_df.alias("source"),
        "target.event_id = source.event_id"
    )
    .whenNotMatchedInsertAll()
    .execute()
)

display(spark.table(table_name))

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_events,
# MAGIC     COUNT(DISTINCT event_id) AS unique_events
# MAGIC FROM workspace.bronze.order_change_events;

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window
from delta.tables import DeltaTable

batch_event_ids = (
    cdc_df
    .select("event_id")
    .distinct()
)

events_df = (
    spark.table(
        "workspace.bronze.order_change_events"
    )
    .join(
        batch_event_ids,
        on="event_id",
        how="inner"
    )
)

# COMMAND ----------

order_schema = """
    order_id INT,
    customer_id INT,
    order_date STRING,
    status STRING,
    total_amount DECIMAL(18,2),
    completed_at STRING,
    shipped_at STRING
"""

parsed_df = (
    events_df
    .withColumn(
        "order_data",
        F.from_json(
            F.when(
                F.col("operation") == "DELETE",
                F.col("old_data")
            ).otherwise(F.col("new_data")),
            order_schema
        )
    )
)

display(parsed_df)

# COMMAND ----------

window = (
    Window
    .partitionBy("order_id")
    .orderBy(F.col("event_id").desc())
)

latest_events = (
    parsed_df
    .withColumn(
        "rn",
        F.row_number().over(window)
    )
    .filter(F.col("rn") == 1)
    .drop("rn")
)

display(latest_events)

# COMMAND ----------

silver_source = latest_events.select(

    F.col("order_id"),

    F.col("order_data.customer_id")
        .alias("customer_id"),

    F.to_timestamp("order_data.order_date")
        .alias("order_date"),

    F.lower(F.trim(F.col("order_data.status")))
        .alias("status"),

    F.col("order_data.total_amount")
        .alias("total_amount"),

    F.to_timestamp("order_data.completed_at")
        .alias("completed_at"),

    F.to_timestamp("order_data.shipped_at")
        .alias("shipped_at"),

    F.col("event_id")
        .alias("last_event_id"),

    F.col("changed_at")
        .alias("last_changed_at"),

    (F.col("operation") == "DELETE")
        .alias("is_deleted"),

    F.current_timestamp()
        .alias("ingestion_timestamp")

)

display(silver_source)

# COMMAND ----------

invalid_records = silver_source.filter(
    F.col("order_id").isNull() |
    F.col("customer_id").isNull() |
    F.col("order_date").isNull() |
    F.col("total_amount").isNull() |
    (F.col("total_amount") < 0) |
    (~F.coalesce(
        F.col("status").isin(
            "pending", "completed", "shipped", "cancelled"
        ),
        F.lit(False)
    ))
)

assert invalid_records.count() == 0, "Invalid CDC records"

# COMMAND ----------

silver_table = DeltaTable.forName(
    spark,
    "workspace.silver.orders"
)

columns = [
    "order_id",
    "customer_id",
    "order_date",
    "status",
    "total_amount",
    "completed_at",
    "shipped_at",
    "last_event_id",
    "last_changed_at",
    "is_deleted",
    "ingestion_timestamp"
]

column_mapping = {
    col: f"source.{col}"
    for col in columns
}

(
    silver_table.alias("target")
    .merge(
        silver_source.alias("source"),
        "target.order_id = source.order_id"
    )
    .whenMatchedUpdate(
        condition="""
            source.last_event_id >
            COALESCE(target.last_event_id, 0)
        """,
        set=column_mapping
    )
    .whenNotMatchedInsert(
        values=column_mapping
    )
    .execute()
)

print("Silver CDC MERGE completed")

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW workspace.silver.active_orders AS
# MAGIC
# MAGIC SELECT *
# MAGIC FROM workspace.silver.orders
# MAGIC WHERE is_deleted = FALSE;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT(DISTINCT order_id) AS unique_orders,
# MAGIC     COUNT_IF(is_deleted = TRUE) AS deleted_orders,
# MAGIC     COUNT_IF(is_deleted = FALSE) AS active_orders,
# MAGIC     COUNT_IF(last_event_id > 0) AS cdc_processed_orders
# MAGIC FROM workspace.silver.orders;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     order_id,
# MAGIC     status,
# MAGIC     total_amount,
# MAGIC     last_event_id,
# MAGIC     last_changed_at,
# MAGIC     is_deleted
# MAGIC FROM workspace.silver.orders
# MAGIC WHERE last_event_id > 0
# MAGIC ORDER BY last_event_id DESC;

# COMMAND ----------

from pyspark.sql import functions as F

events_df = spark.table(
    "workspace.bronze.order_change_events"
)

affected_orders = (
    events_df
    .select("order_id")
    .distinct()
)

silver_changes = (
    spark.table("workspace.silver.orders")
    .join(
        affected_orders,
        on="order_id",
        how="inner"
    )
    .select(
        "order_id",
        "customer_id",
        "order_date",
        "status",
        "total_amount",
        "completed_at",
        "shipped_at",
        "last_event_id",
        "last_changed_at",
        "is_deleted",
        "ingestion_timestamp"
    )
)

display(silver_changes)


# COMMAND ----------

export_path = (
    "/Volumes/workspace/silver/exports/"
    f"orders_cdc/batch_id={batch_id}"
)

silver_changes.coalesce(1) \
    .write \
    .mode("overwrite") \
    .parquet(export_path)

print("Export completed:", export_path)

display(dbutils.fs.ls(export_path))

# COMMAND ----------

