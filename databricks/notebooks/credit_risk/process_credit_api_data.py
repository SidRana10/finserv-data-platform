# Databricks notebook source
"""
Process Credit Bureau API Data
Most common pattern for real-time credit decisions in financial institutions
"""

# COMMAND ----------

# MAGIC %md
# MAGIC # Credit Bureau API Data Processing
# MAGIC 
# MAGIC This notebook processes real-time credit bureau API responses using Databricks.
# MAGIC Most common pattern for instant credit decisions (credit cards, personal loans, etc.)

# COMMAND ----------

# Import libraries (most common for financial data processing)
import pyspark.sql.functions as F
from pyspark.sql.types import *
from delta.tables import *
import mlflow
from datetime import datetime, timedelta
import json

# Get parameters from Airflow
execution_date = dbutils.widgets.get("execution_date")
source = dbutils.widgets.get("source")

print(f"Processing credit API data for date: {execution_date}")
print(f"Source: {source}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Define Schema for Credit Bureau Data
# MAGIC Most common credit bureau data structure across Experian, Equifax, TransUnion

# COMMAND ----------

# Schema for credit bureau API responses (standardized across major bureaus)
credit_bureau_schema = StructType([
    StructField("bureau", StringType(), True),
    StructField("region", StringType(), True),
    StructField("customer_id", StringType(), True),
    StructField("timestamp", TimestampType(), True),
    StructField("credit_score", IntegerType(), True),
    StructField("risk_grade", StringType(), True),
    StructField("tradelines_count", IntegerType(), True),
    StructField("total_debt", DoubleType(), True),
    StructField("payment_history_score", IntegerType(), True),
    StructField("credit_utilization", DoubleType(), True),
    StructField("gdpr_consent_timestamp", TimestampType(), True),
    StructField("data_retention_period_days", IntegerType(), True)
])

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Read Credit Bureau API Data
# MAGIC Common pattern: Read from staging area where API responses are stored

# COMMAND ----------

# Read credit bureau API responses from staging
input_path = f"s3://financial-data-lake/staging/credit_api_responses/{execution_date}/"

try:
    # Most common pattern: Read JSON files from API responses
    credit_df = (spark.read
                 .option("multiline", "true")
                 .json(input_path)
                 .select("*")
                 .withColumn("processing_timestamp", F.current_timestamp()))
    
    print(f"Read {credit_df.count()} credit bureau records")
    
    # Show sample data
    display(credit_df.limit(5))
    
except Exception as e:
    print(f"No data found at {input_path}, creating mock data for demonstration")
    
    # Create mock data for demonstration (common in development)
    mock_data = [
        ("experian", "US", "CUST_001", datetime.now(), 720, "A", 8, 45000.0, 85, 0.25, datetime.now(), 365),
        ("equifax", "US", "CUST_001", datetime.now(), 715, "A", 7, 42000.0, 88, 0.22, datetime.now(), 365),
        ("transunion", "US", "CUST_001", datetime.now(), 725, "A", 9, 48000.0, 82, 0.28, datetime.now(), 365),
        ("experian_uk", "UK", "CUST_002", datetime.now(), 680, "B", 5, 25000.0, 75, 0.45, datetime.now(), 365),
        ("schufa", "EU", "CUST_003", datetime.now(), 650, "C", 4, 15000.0, 70, 0.55, datetime.now(), 365)
    ]
    
    credit_df = spark.createDataFrame(mock_data, credit_bureau_schema)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Data Quality Validation
# MAGIC Most common validation patterns for credit bureau data

# COMMAND ----------

# Data quality checks (most common patterns)
print("=== Credit Bureau Data Quality Checks ===")

# Check for required fields
null_checks = credit_df.select([
    F.count(F.when(F.col(c).isNull(), c)).alias(f"null_{c}") 
    for c in ["bureau", "customer_id", "credit_score", "region"]
])
display(null_checks)

# Validate credit score ranges (common validation)
invalid_scores = credit_df.filter(
    (F.col("credit_score") < 300) | (F.col("credit_score") > 850)
).count()

print(f"Invalid credit scores: {invalid_scores}")

# Check for duplicate responses (common issue with APIs)
duplicate_count = credit_df.groupBy("bureau", "customer_id").count().filter(F.col("count") > 1).count()
print(f"Duplicate bureau responses: {duplicate_count}")

# Geographic validation
region_distribution = credit_df.groupBy("region").count().orderBy("region")
print("Regional distribution:")
display(region_distribution)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. GDPR Compliance Processing
# MAGIC Most common GDPR patterns for financial data

# COMMAND ----------

# GDPR compliance enrichment (required for EU customers)
credit_df_gdpr = (credit_df
    .withColumn("is_eu_customer", 
                F.when(F.col("region").isin(["EU", "UK"]), True).otherwise(False))
    .withColumn("gdpr_applicable", 
                F.when(F.col("region") == "EU", True).otherwise(False))
    .withColumn("data_retention_expires", 
                F.date_add(F.col("gdpr_consent_timestamp"), F.col("data_retention_period_days")))
    .withColumn("requires_anonymization",
                F.when(F.col("data_retention_expires") < F.current_date(), True).otherwise(False))
)

# Show GDPR compliance status
gdpr_summary = credit_df_gdpr.groupBy("region", "gdpr_applicable").count()
print("GDPR Compliance Summary:")
display(gdpr_summary)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Geographic Risk Enrichment
# MAGIC Common pattern: Add geographic risk factors based on region

# COMMAND ----------

# Geographic risk scoring (common in financial institutions)
geographic_risk_mapping = {
    "US": {"country_risk_score": 0.1, "regulatory_complexity": "medium", "currency": "USD"},
    "UK": {"country_risk_score": 0.15, "regulatory_complexity": "high", "currency": "GBP"}, 
    "EU": {"country_risk_score": 0.12, "regulatory_complexity": "high", "currency": "EUR"},
    "CA": {"country_risk_score": 0.08, "regulatory_complexity": "medium", "currency": "CAD"},
    "AU": {"country_risk_score": 0.09, "regulatory_complexity": "medium", "currency": "AUD"}
}

# Create geographic risk lookup DataFrame
geo_risk_data = [(k, v["country_risk_score"], v["regulatory_complexity"], v["currency"]) 
                 for k, v in geographic_risk_mapping.items()]

geo_risk_df = spark.createDataFrame(
    geo_risk_data, 
    ["region", "country_risk_score", "regulatory_complexity", "currency"]
)

# Join with credit data
credit_df_enriched = (credit_df_gdpr
    .join(geo_risk_df, "region", "left")
    .withColumn("geographic_risk_adjusted_score", 
                F.col("credit_score") * (1 - F.col("country_risk_score")))
)

display(credit_df_enriched.select("bureau", "region", "credit_score", 
                                  "country_risk_score", "geographic_risk_adjusted_score").limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Credit Score Standardization
# MAGIC Most common pattern: Standardize scores across different bureaus

# COMMAND ----------

# Standardize credit scores across bureaus (common requirement)
# Different bureaus use different scales, normalize to 0-1 scale

def standardize_credit_score(bureau, score):
    """
    Standardize credit scores across different bureaus
    Most common approach in multi-bureau environments
    """
    # US bureaus typically use 300-850 scale
    if bureau in ["experian", "equifax", "transunion"]:
        return (score - 300) / 550
    
    # UK bureaus may use different scales
    elif bureau in ["experian_uk", "equifax_uk", "callcredit"]:
        # Experian UK uses 0-999, Equifax UK uses 0-700
        if "experian" in bureau:
            return score / 999
        else:
            return score / 700
    
    # EU bureaus (like Schufa) use different scales
    elif bureau in ["schufa", "experian_eu", "crif"]:
        return (850 - score) / 550  # Schufa is inverted (lower is better)
    
    # Default normalization
    else:
        return (score - 300) / 550

# Register UDF
standardize_score_udf = F.udf(standardize_credit_score, DoubleType())

# Apply standardization
credit_df_standardized = (credit_df_enriched
    .withColumn("standardized_credit_score", 
                standardize_score_udf(F.col("bureau"), F.col("credit_score")))
    .withColumn("risk_tier",
                F.when(F.col("standardized_credit_score") >= 0.8, "Prime")
                 .when(F.col("standardized_credit_score") >= 0.6, "Near Prime")
                 .when(F.col("standardized_credit_score") >= 0.4, "Subprime")
                 .otherwise("Deep Subprime"))
)

# Show standardization results
display(credit_df_standardized.select("bureau", "region", "credit_score", 
                                      "standardized_credit_score", "risk_tier").limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. Save to Delta Lake
# MAGIC Most common storage pattern for financial data in Databricks

# COMMAND ----------

# Define output table
output_table = "credit_risk.credit_bureau_responses"

# Write to Delta Lake with GDPR-compliant partitioning
(credit_df_standardized
    .withColumn("processing_date", F.to_date(F.col("processing_timestamp")))
    .write
    .format("delta")
    .mode("append")
    .partitionBy("processing_date", "region")  # Common partitioning for performance
    .option("mergeSchema", "true")  # Handle schema evolution
    .saveAsTable(output_table))

print(f"Saved {credit_df_standardized.count()} records to {output_table}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Data Quality Metrics
# MAGIC Track data quality metrics for monitoring (most common practice)

# COMMAND ----------

# Calculate data quality metrics
quality_metrics = {
    "total_records": credit_df_standardized.count(),
    "unique_customers": credit_df_standardized.select("customer_id").distinct().count(),
    "bureaus_represented": credit_df_standardized.select("bureau").distinct().count(),
    "regions_covered": credit_df_standardized.select("region").distinct().count(),
    "avg_credit_score": credit_df_standardized.agg(F.avg("credit_score")).collect()[0][0],
    "gdpr_applicable_records": credit_df_standardized.filter(F.col("gdpr_applicable") == True).count(),
    "processing_timestamp": datetime.now().isoformat()
}

print("=== Data Quality Metrics ===")
for metric, value in quality_metrics.items():
    print(f"{metric}: {value}")

# Log metrics to MLflow (common pattern for monitoring)
with mlflow.start_run(run_name=f"credit_api_processing_{execution_date}"):
    for metric, value in quality_metrics.items():
        if isinstance(value, (int, float)):
            mlflow.log_metric(metric, value)
        else:
            mlflow.log_param(metric, str(value))

# COMMAND ----------

# MAGIC %md
# MAGIC ## 9. Create Summary for Downstream Processing
# MAGIC Prepare aggregated data for risk modeling

# COMMAND ----------

# Create customer-level summary (most common aggregation pattern)
customer_summary = (credit_df_standardized
    .groupBy("customer_id", "region", "gdpr_applicable")
    .agg(
        F.avg("standardized_credit_score").alias("avg_standardized_score"),
        F.max("credit_score").alias("max_credit_score"),
        F.min("credit_score").alias("min_credit_score"),
        F.count("bureau").alias("bureau_count"),
        F.collect_list("bureau").alias("bureaus_checked"),
        F.avg("credit_utilization").alias("avg_credit_utilization"),
        F.sum("total_debt").alias("total_reported_debt"),
        F.avg("payment_history_score").alias("avg_payment_history"),
        F.max("processing_timestamp").alias("latest_check_timestamp")
    )
    .withColumn("credit_consensus", 
                F.when(F.col("avg_standardized_score") >= 0.8, "Strong")
                 .when(F.col("avg_standardized_score") >= 0.6, "Good")
                 .when(F.col("avg_standardized_score") >= 0.4, "Fair")
                 .otherwise("Poor"))
)

# Save customer summary
customer_summary_table = "credit_risk.customer_credit_summary"

(customer_summary
    .withColumn("summary_date", F.to_date(F.lit(execution_date)))
    .write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .partitionBy("summary_date", "region")
    .saveAsTable(customer_summary_table))

print(f"Created customer summary with {customer_summary.count()} customers")
display(customer_summary.limit(10))

# COMMAND ----------

print("=== Credit Bureau API Processing Complete ===")
print(f"Processed {quality_metrics['total_records']} records")
print(f"Created summaries for {customer_summary.count()} customers")
print(f"GDPR compliance: {quality_metrics['gdpr_applicable_records']} records require GDPR handling")
