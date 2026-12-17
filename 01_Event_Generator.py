# Databricks notebook source
from pyspark.sql import functions as F

events_df = spark.range(1000)

events_df = events_df.withColumn("event_id", F.concat(F.lit("EVT"), F.col("id")))

events_df = events_df.withColumn("customer_id", F.concat(F.lit("CUST"), (F.col("id") % 100).cast("string")))

events_df = events_df.withColumn("source", F.when(F.col("id") % 3 == 0, "mobile_app").when(F.col("id") % 3 == 1, "website").otherwise("pos"))

events_df = events_df.withColumn("event_type", F.when(F.col("id") % 4 == 0, "purchase").when(F.col("id") % 4 == 1, "add_to_cart").when(F.col("id") % 4 == 2, "view_menu").otherwise("app_open"))

events_df = events_df.withColumn("amount", (F.col("id") % 500 + 100).cast("double"))

events_df = events_df.withColumn("country", F.when(F.col("id") % 2 == 0, "US").otherwise("CA"))

events_df = events_df.withColumn("marketing_consent", F.col("id") % 2 == 0)

events_df = events_df.withColumn("event_timestamp", F.current_timestamp())

events_df = events_df.drop("id")

display(events_df.limit(10))

events_df.write.format("delta").mode("overwrite").saveAsTable("workspace.mctrust.bronze_events")

print("1,000 events saved successfully!")

result = spark.sql("SELECT COUNT(*) AS total_events FROM workspace.mctrust.bronze_events")

display(result)