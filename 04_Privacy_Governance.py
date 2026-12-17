# Databricks notebook source
from pyspark.sql import functions as F

df = spark.table("workspace.mctrust.validated_events")

pii_columns = ["customer_id", "email", "phone", "name"]

detected_pii = [col for col in pii_columns if col in df.columns]

print("Detected PII Columns:", detected_pii)

eligible_events = df.filter(F.col("marketing_consent") == True)

blocked_events = df.filter(F.col("marketing_consent") == False)

eligible_events.write.format("delta").mode("overwrite").saveAsTable("workspace.mctrust.marketing_eligible_events")

blocked_events.write.format("delta").mode("overwrite").saveAsTable("workspace.mctrust.marketing_blocked_events")

print("Eligible Events:", eligible_events.count())

print("Blocked Events:", blocked_events.count())

dsar_customer = "CUST10"

dsar_records = df.filter(F.col("customer_id") == dsar_customer)

print("DSAR Customer:", dsar_customer)

print("Records Found:", dsar_records.count())

display(dsar_records)

dsar_remaining = df.filter(F.col("customer_id") != dsar_customer)

dsar_remaining.write.format("delta").mode("overwrite").saveAsTable("workspace.mctrust.dsar_demo_remaining")

print("DSAR Simulation Completed")