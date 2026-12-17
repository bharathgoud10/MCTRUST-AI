# Databricks notebook source
from pyspark.sql import functions as F

df = spark.table("workspace.mctrust.bronze_events")

expected_schema = {"event_id": "string", "customer_id": "string", "source": "string", "event_type": "string", "amount": "double", "country": "string", "marketing_consent": "boolean"}

actual_schema = {field.name: field.dataType.simpleString() for field in df.schema.fields}

schema_errors = []

for column, expected_type in expected_schema.items():

    if column not in actual_schema:

            schema_errors.append("Missing column: " + column)

    elif actual_schema[column] != expected_type:

            schema_errors.append("Type mismatch: " + column)


print("Original Schema Errors:", schema_errors)

drift_df = df.withColumn("amount", F.col("amount").cast("string"))

drift_schema = {field.name: field.dataType.simpleString() for field in drift_df.schema.fields}

drift_errors = []

for column, expected_type in expected_schema.items():

    if column not in drift_schema:

        drift_errors.append("Missing column: " + column)

    elif drift_schema[column] != expected_type:

        drift_errors.append("Type mismatch: " + column)


print("Detected Schema Drift:", drift_errors)

invalid_df = drift_df.withColumn("amount", F.when(F.col("event_id") == "EVT10", "INVALID_AMOUNT").otherwise(F.col("amount")))

valid_events = invalid_df.filter(F.expr("try_cast(amount AS DOUBLE)").isNotNull()).withColumn("amount", F.expr("try_cast(amount AS DOUBLE)"))

quarantine_events = invalid_df.filter(F.expr("try_cast(amount AS DOUBLE)").isNull())

valid_events.write.format("delta").mode("overwrite").saveAsTable("workspace.mctrust.validated_events")

quarantine_events.write.format("delta").mode("overwrite").saveAsTable("workspace.mctrust.quarantine_events")

print("Valid Events:", valid_events.count())

print("Quarantined Events:", quarantine_events.count())

display(quarantine_events)