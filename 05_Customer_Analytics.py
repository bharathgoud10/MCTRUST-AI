# Databricks notebook source
from pyspark.sql import functions as F

df = spark.table("workspace.mctrust.validated_events")

customer_activity = df.groupBy("customer_id").agg(F.sum(F.when(F.col("event_type") == "purchase", 1).otherwise(0)).alias("purchase_count"), F.sum(F.when(F.col("event_type") == "purchase", F.col("amount")).otherwise(0)).alias("total_spend"))

customer_segments = customer_activity.withColumn("segment", F.when(F.col("purchase_count") >= 5, "Frequent Buyer").when(F.col("purchase_count") >= 2, "Regular Buyer").when(F.col("purchase_count") == 1, "Occasional Buyer").otherwise("No Purchase"))

customer_segments.write.format("delta").mode("overwrite").saveAsTable("workspace.mctrust.customer_segments")

display(customer_segments.groupBy("segment").count())