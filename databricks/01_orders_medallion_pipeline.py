# Databricks notebook source
print('python')

# COMMAND ----------

spark.sql("SHOW CATALOGS").show()

# COMMAND ----------

spark.sql("SELECT current_catalog()").show()

# COMMAND ----------

for layer in ["bronze", "silver", "gold"]:
    spark.sql(f"""
        CREATE SCHEMA IF NOT EXISTS workspace.{layer}
    """)

# COMMAND ----------

spark.sql("SHOW SCHEMAS IN workspace").show()

# COMMAND ----------

spark.sql("""
    CREATE VOLUME IF NOT EXISTS
    workspace.bronze.raw_orders
""")

# COMMAND ----------

spark.sql("""
    SHOW VOLUMES IN workspace.bronze
""").show()

# COMMAND ----------

volume_path = "/Volumes/workspace/bronze/raw_orders"

display(dbutils.fs.ls(volume_path))

# COMMAND ----------

spark.sql("""
    SHOW GRANTS ON VOLUME workspace.bronze.raw_orders
""").show(truncate=False)

# COMMAND ----------

spark.sql("SELECT current_user()").show(truncate=False)

# COMMAND ----------

spark.sql("""
    DESCRIBE VOLUME workspace.bronze.raw_orders
""").show(truncate=False)

# COMMAND ----------

volume_path = "/Volumes/workspace/bronze/raw_orders"

dbutils.fs.mkdirs(f"{volume_path}/orders")

# COMMAND ----------

dbutils.fs.put(
    f"{volume_path}/orders/test.json",
    '{"test": true}',
    overwrite=True
)

# COMMAND ----------

display(dbutils.fs.ls(f"{volume_path}/orders"))

# COMMAND ----------

from pyspark.sql import functions as F

schema = """
    order_id INT,
    customer_id INT,
    order_date STRING,
    status STRING,
    total_amount DECIMAL(18,2),
    completed_at STRING,
    shipped_at STRING
"""

base_path = "/Volumes/workspace/bronze/raw_orders/orders"

processing_date = "2026-11-28"

# COMMAND ----------

def read_orders(date_type):

    path = (
        f"{base_path}/{date_type}="
        f"{processing_date}/orders.json"
    )

    return (
        spark.read
        .schema(schema)
        .option("multiLine", "true")
        .option("mode", "FAILFAST")
        .json(path)
        .withColumn("extraction_type", F.lit(date_type))
        .withColumn("source_file", F.lit(path))
    )

completed_df = read_orders("completed_date")

shipped_df = read_orders("shipped_date")

# COMMAND ----------

bronze_df = (
    completed_df
    .unionByName(shipped_df)
    .withColumn(
        "processing_date",
        F.lit(processing_date).cast("date")
    )
    .withColumn(
        "ingestion_timestamp",
        F.current_timestamp()
    )
)

display(bronze_df)

# COMMAND ----------

table_name = "workspace.bronze.orders"

if not spark.catalog.tableExists(table_name):

    bronze_df.write \
        .format("delta") \
        .mode("overwrite") \
        .saveAsTable(table_name)

else:

    bronze_df.write \
        .format("delta") \
        .mode("overwrite") \
        .option(
            "replaceWhere",
            f"processing_date = '{processing_date}'"
        ) \
        .saveAsTable(table_name)

# COMMAND ----------

print("Completed records:", completed_df.count())

print("Shipped records:", shipped_df.count())

print("Combined records:", bronze_df.count())

display(
    spark.table("workspace.bronze.orders")
    .groupBy("processing_date", "extraction_type")
    .count()
)

# COMMAND ----------

from pyspark.sql import functions as F
from pyspark.sql.window import Window

bronze_df = spark.table("workspace.bronze.orders")

display(bronze_df)

# COMMAND ----------

clean_df = (
    bronze_df
    .withColumn("order_date", F.to_timestamp("order_date"))
    .withColumn("completed_at", F.to_timestamp("completed_at"))
    .withColumn("shipped_at", F.to_timestamp("shipped_at"))
    .withColumn("status", F.lower(F.trim("status")))
    .filter(F.col("order_id").isNotNull())
    .filter(F.col("customer_id").isNotNull())
    .filter(F.col("order_date").isNotNull())
    .filter(F.col("total_amount") >= 0)
    .filter(
        F.col("status").isin(
            "pending", "completed", "shipped", "cancelled"
        )
    )
)

# COMMAND ----------

window = Window.partitionBy("order_id").orderBy(
    F.col("shipped_at").desc_nulls_last(),
    F.col("completed_at").desc_nulls_last(),
    F.col("ingestion_timestamp").desc(),
    F.col("extraction_type").desc()
)

silver_df = (
    clean_df
    .withColumn("rn", F.row_number().over(window))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

display(silver_df)

# COMMAND ----------

silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.silver.orders")

# COMMAND ----------

silver = spark.table("workspace.silver.orders")

bronze_count = bronze_df.count()
clean_count = clean_df.count()
silver_count = silver.count()
unique_count = silver.select("order_id").distinct().count()

print("Bronze records:", bronze_count)
print("Rejected records:", bronze_count - clean_count)
print("Duplicate records removed:", clean_count - silver_count)
print("Silver records:", silver_count)
print("Unique orders:", unique_count)

assert silver_count == unique_count, "Duplicate orders detected"

print("Silver validation successful!")

# COMMAND ----------

display(silver.groupBy("status").count())

# COMMAND ----------

spark.sql("""
    CREATE VOLUME IF NOT EXISTS
    workspace.silver.exports
""")

# COMMAND ----------

silver_df = spark.table("workspace.silver.orders")

export_path = "/Volumes/workspace/silver/exports/orders"

(
    silver_df
    .coalesce(1)
    .write
    .mode("overwrite")
    .parquet(export_path)
)

print("Silver records exported:", silver_df.count())

# COMMAND ----------

display(dbutils.fs.ls(export_path))