# Databricks notebook source
from pyspark.sql import functions as F

bronze_df = spark.table("workspace.mctrust.bronze_events")

# print("Generated Events:", bronze_df.count())

# display(bronze_df.limit(10))

api_df = bronze_df.filter(~F.col("event_id").isin([f"EVT{i}" for i in range(50)]))

api_df.write.format("delta").mode("overwrite").saveAsTable("workspace.mctrust.api_events")

# print("API Received:", api_df.count())
processing_df = api_df.filter(~F.col("event_id").isin([f"EVT{i}" for i in range(50, 80)]))

processing_df.write.format("delta").mode("overwrite").saveAsTable("workspace.mctrust.processing_events")

# print("Processed Events:", processing_df.count())

landed_df = processing_df.filter(~F.col("event_id").isin([f"EVT{i}" for i in range(80, 100)]))

landed_df.write.format("delta").mode("overwrite").saveAsTable("workspace.mctrust.landed_events")

# print("Landed Events:", landed_df.count())

generated = bronze_df.count()

api = api_df.count()

processed = processing_df.count()

landed = landed_df.count()

# print("Generated:", generated)

# print("API Received:", api)

# print("Processed:", processed)

# print("Landed:", landed)

# print("API Loss:", generated - api)

# print("Processing Loss:", api - processed)

# print("Landing Loss:", processed - landed)

# total_loss = generated - landed

# print("Total Missing Events:", total_loss)

# delivery_rate = (landed / generated) * 100

# print("Delivery Rate:", delivery_rate, "%")

missing_events = bronze_df.join(landed_df, on="event_id", how="left_anti")

# print("Total Missing Event IDs:", missing_events.count())

# display(missing_events.select("event_id", "source", "event_type"))

# monitoring_data = [("Generated", generated, 0), ("API Received", api, generated - api), ("Processed", processed, api - processed), ("Data Lake Landed", landed, processed - landed)]

# monitoring_df = spark.createDataFrame(monitoring_data, ["stage", "event_count", "events_lost"])

# monitoring_df.write.format("delta").mode("overwrite").saveAsTable("workspace.mctrust.event_monitoring")

# display(monitoring_df)

display(spark.sql("SELECT * FROM workspace.mctrust.event_monitoring"))

# COMMAND ----------

