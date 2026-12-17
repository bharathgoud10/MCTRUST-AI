# Databricks notebook source
from pyspark.sql import functions as F

def data_trust_copilot(question):

    question = question.lower()

    if "missing" in question or "loss" in question:

        df = spark.table("workspace.mctrust.event_monitoring")

        display(df)

        total_loss = df.agg(F.sum("events_lost")).collect()[0][0]

        return f"Total missing events: {total_loss}. Review pipeline stages to identify the largest loss."

    elif "schema" in question or "invalid" in question:

        invalid_count = spark.table("workspace.mctrust.quarantine_events").count()

        return f"Schema validation identified {invalid_count} quarantined events. Review malformed payloads."

    elif "privacy" in question or "consent" in question:

        blocked = spark.table("workspace.mctrust.marketing_blocked_events").count()

        return f"{blocked} event records are blocked from marketing under the demonstration consent rule."

    elif "segment" in question or "customer" in question:

        display(spark.table("workspace.mctrust.customer_segments"))

        return "Customer segments have been generated using purchase frequency."

    elif "funnel" in question:

        display(spark.table("workspace.mctrust.funnel_data"))

        return "Displaying event participation counts. A true sequential funnel requires ordered customer journeys."

    else:

        return "Ask about event loss, schema validation, privacy, customer segments, or funnel analysis."


question = "Show customer segments"

answer = data_trust_copilot(question)

print("Copilot:", answer)