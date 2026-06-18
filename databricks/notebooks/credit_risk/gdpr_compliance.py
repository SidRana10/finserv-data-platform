# Databricks notebook source
"""
GDPR Compliance Processing for Financial Data
Most common GDPR patterns for financial institutions processing credit data
"""

# COMMAND ----------

# MAGIC %md
# MAGIC # GDPR Compliance Processing
# MAGIC 
# MAGIC This notebook implements the most common GDPR compliance patterns for financial institutions:
# MAGIC - Data retention management
# MAGIC - Right to be forgotten (erasure)
# MAGIC - Data anonymization
# MAGIC - Consent management
# MAGIC - Geographic data residency

# COMMAND ----------

import pyspark.sql.functions as F
from pyspark.sql.types import *
from delta.tables import *
from datetime import datetime, timedelta
import hashlib

# Get parameters
execution_date = dbutils.widgets.get("execution_date")
retention_policy_days = int(dbutils.widgets.get("retention_policy_days"))
anonymization_required = dbutils.widgets.get("anonymization_required").lower() == "true"

print(f"GDPR Processing for date: {execution_date}")
print(f"Retention policy: {retention_policy_days} days")
print(f"Anonymization required: {anonymization_required}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 1. Data Inventory and Classification
# MAGIC Most common GDPR requirement: Know what personal data you have

# COMMAND ----------

# Define PII classifications (most common in financial services)
pii_classifications = {
    "high_risk": [
        "customer_id", "account_number", "ssn", "national_id", 
        "phone_number", "email", "address", "ip_address"
    ],
    "medium_risk": [
        "name", "date_of_birth", "employer", "income", 
        "transaction_details", "device_id"
    ],
    "low_risk": [
        "city", "state", "country", "age_bracket", 
        "income_bracket", "credit_score_range"
    ]
}

# Tables containing personal data (common financial data tables)
gdpr_tables = [
    "credit_risk.credit_bureau_responses",
    "credit_risk.customer_credit_summary", 
    "credit_risk.transaction_data",
    "credit_risk.customer_demographics",
    "credit_risk.open_banking_data"
]

print("=== GDPR Data Inventory ===")
for table in gdpr_tables:
    try:
        df = spark.table(table)
        record_count = df.count()
        
        # Check for EU/UK customers (subject to GDPR)
        if "region" in df.columns:
            gdpr_records = df.filter(F.col("region").isin(["EU", "UK"])).count()
            print(f"{table}: {record_count:,} total records, {gdpr_records:,} GDPR-applicable")
        else:
            print(f"{table}: {record_count:,} total records")
            
    except Exception as e:
        print(f"{table}: Table not found or error - {e}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 2. Consent Management
# MAGIC Track and validate data processing consent (GDPR requirement)

# COMMAND ----------

# Create consent tracking table (most common pattern)
consent_schema = StructType([
    StructField("customer_id", StringType(), False),
    StructField("consent_type", StringType(), False),
    StructField("consent_given", BooleanType(), False),
    StructField("consent_timestamp", TimestampType(), False),
    StructField("consent_version", StringType(), False),
    StructField("data_categories", ArrayType(StringType()), False),
    StructField("retention_period_days", IntegerType(), False),
    StructField("withdrawal_timestamp", TimestampType(), True),
    StructField("legal_basis", StringType(), False)
])

# Mock consent data (in production, this comes from consent management platform)
consent_data = [
    ("CUST_001", "credit_assessment", True, datetime(2024, 1, 1), "v2.1", 
     ["credit_score", "payment_history", "debt_info"], 365, None, "legitimate_interest"),
    ("CUST_002", "marketing", True, datetime(2024, 1, 15), "v2.1",
     ["preferences", "contact_info"], 730, None, "consent"),
    ("CUST_003", "credit_assessment", False, datetime(2024, 2, 1), "v2.1",
     ["credit_score"], 365, datetime(2024, 2, 15), "consent_withdrawn"),
]

consent_df = spark.createDataFrame(consent_data, consent_schema)

# Save consent tracking
consent_df.write.format("delta").mode("overwrite").saveAsTable("gdpr.customer_consent")

print("Created consent tracking table")
display(consent_df)

# COMMAND ----------

# MAGIC %md
# MAGIC ## 3. Data Retention Management
# MAGIC Most common GDPR pattern: Automatic data expiry based on retention policies

# COMMAND ----------

# Check data retention compliance
def check_retention_compliance(table_name):
    """Check which records exceed retention policy"""
    
    try:
        df = spark.table(table_name)
        
        # Look for timestamp columns (common patterns)
        timestamp_cols = [col for col in df.columns 
                         if any(keyword in col.lower() 
                               for keyword in ['timestamp', 'date', 'created', 'updated'])]
        
        if not timestamp_cols:
            print(f"{table_name}: No timestamp columns found")
            return None
            
        # Use the first timestamp column found
        timestamp_col = timestamp_cols[0]
        print(f"Using timestamp column: {timestamp_col}")
        
        # Calculate retention expiry
        retention_cutoff = F.date_sub(F.current_date(), retention_policy_days)
        
        expired_records = (df
            .withColumn("retention_expired", 
                       F.col(timestamp_col) < retention_cutoff)
            .filter(F.col("retention_expired") == True))
        
        expired_count = expired_records.count()
        total_count = df.count()
        
        print(f"{table_name}: {expired_count:,} of {total_count:,} records exceed retention policy")
        
        return expired_records
        
    except Exception as e:
        print(f"Error checking {table_name}: {e}")
        return None

# Check all GDPR tables for retention compliance
print("=== Data Retention Compliance Check ===")
expired_data = {}

for table in gdpr_tables:
    expired_df = check_retention_compliance(table)
    if expired_df is not None:
        expired_data[table] = expired_df

# COMMAND ----------

# MAGIC %md
# MAGIC ## 4. Data Anonymization
# MAGIC Most common GDPR pattern: Anonymize expired personal data

# COMMAND ----------

def anonymize_pii_field(value, field_type):
    """
    Anonymize PII fields using common patterns
    """
    if value is None:
        return None
        
    # Hash-based anonymization (most common for IDs)
    if field_type in ["customer_id", "account_number", "ssn"]:
        return hashlib.sha256(str(value).encode()).hexdigest()[:12]
    
    # Generalization (common for demographic data)
    elif field_type == "age":
        age_bracket = (int(value) // 10) * 10
        return f"{age_bracket}s"
    
    elif field_type == "income":
        income_bracket = (int(value) // 25000) * 25000
        return f"{income_bracket}-{income_bracket + 24999}"
    
    # Suppression (complete removal)
    elif field_type in ["email", "phone", "address"]:
        return "[REDACTED]"
    
    # Geographic generalization
    elif field_type in ["city", "postal_code"]:
        return "[REGION_WITHHELD]"
    
    # Default: keep as is for non-PII
    else:
        return value

# Register anonymization UDF
anonymize_udf = F.udf(anonymize_pii_field, StringType())

# Example: Anonymize expired credit bureau data
if "credit_risk.credit_bureau_responses" in expired_data:
    expired_credit_df = expired_data["credit_risk.credit_bureau_responses"]
    
    # Apply anonymization to PII fields
    anonymized_df = (expired_credit_df
        .withColumn("customer_id_anon", anonymize_udf(F.col("customer_id"), F.lit("customer_id")))
        .withColumn("original_customer_id", F.col("customer_id"))
        .drop("customer_id")
        .withColumnRenamed("customer_id_anon", "customer_id")
        .withColumn("anonymization_timestamp", F.current_timestamp())
        .withColumn("anonymization_method", F.lit("sha256_hash"))
    )
    
    # Save anonymized data to separate table
    (anonymized_df
        .write
        .format("delta")
        .mode("append")
        .saveAsTable("gdpr.anonymized_credit_data"))
    
    print(f"Anonymized {anonymized_df.count()} expired credit records")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 5. Right to be Forgotten (Data Erasure)
# MAGIC GDPR Article 17: Right to erasure implementation

# COMMAND ----------

def process_erasure_requests():
    """
    Process customer data erasure requests
    Most common GDPR operational pattern
    """
    
    # Mock erasure requests (in production, comes from customer service system)
    erasure_requests = [
        {"customer_id": "CUST_003", "request_date": "2024-01-15", "status": "pending"},
        {"customer_id": "CUST_007", "request_date": "2024-01-20", "status": "pending"}
    ]
    
    erasure_log = []
    
    for request in erasure_requests:
        customer_id = request["customer_id"]
        print(f"\nProcessing erasure request for customer: {customer_id}")
        
        # Erase from all tables containing customer data
        for table in gdpr_tables:
            try:
                df = spark.table(table)
                
                if "customer_id" in df.columns:
                    records_before = df.count()
                    records_to_delete = df.filter(F.col("customer_id") == customer_id).count()
                    
                    if records_to_delete > 0:
                        # In production, would actually delete the records
                        # df.filter(F.col("customer_id") != customer_id).write.format("delta").mode("overwrite").saveAsTable(table)
                        
                        print(f"  {table}: Would delete {records_to_delete} records")
                        
                        erasure_log.append({
                            "customer_id": customer_id,
                            "table_name": table,
                            "records_deleted": records_to_delete,
                            "erasure_timestamp": datetime.now().isoformat()
                        })
                    else:
                        print(f"  {table}: No records found")
                        
            except Exception as e:
                print(f"  Error processing {table}: {e}")
    
    # Log erasure actions (required for GDPR compliance)
    if erasure_log:
        erasure_df = spark.createDataFrame(erasure_log)
        erasure_df.write.format("delta").mode("append").saveAsTable("gdpr.erasure_log")
        
        print(f"\nLogged {len(erasure_log)} erasure actions")

# Process erasure requests
process_erasure_requests()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 6. Geographic Data Residency
# MAGIC Ensure EU customer data stays in EU (common GDPR requirement)

# COMMAND ----------

# Check data residency compliance
def validate_data_residency():
    """
    Ensure EU customer data is stored in EU regions
    Common GDPR compliance requirement
    """
    
    # Define compliant storage locations
    eu_compliant_regions = ["eu-west-1", "eu-central-1", "europe-west1"]
    current_region = "us-east-1"  # Example: current cluster region
    
    compliance_issues = []
    
    for table in gdpr_tables:
        try:
            df = spark.table(table)
            
            if "region" in df.columns:
                eu_customer_count = df.filter(F.col("region") == "EU").count()
                
                if eu_customer_count > 0 and current_region not in eu_compliant_regions:
                    compliance_issues.append({
                        "table": table,
                        "issue": "EU customer data in non-EU region",
                        "eu_customers": eu_customer_count,
                        "current_region": current_region,
                        "required_regions": eu_compliant_regions
                    })
                    
        except Exception as e:
            print(f"Error checking {table}: {e}")
    
    if compliance_issues:
        print("=== Data Residency Compliance Issues ===")
        for issue in compliance_issues:
            print(f"⚠️  {issue['table']}: {issue['eu_customers']} EU customers in {issue['current_region']}")
            print(f"   Required regions: {issue['required_regions']}")
    else:
        print("✅ All data residency requirements are met")
    
    return compliance_issues

# Validate data residency
residency_issues = validate_data_residency()

# COMMAND ----------

# MAGIC %md
# MAGIC ## 7. GDPR Compliance Dashboard Data
# MAGIC Create summary data for compliance reporting

# COMMAND ----------

# Generate GDPR compliance metrics
compliance_metrics = {
    "total_gdpr_customers": 0,
    "customers_with_consent": 0,
    "expired_data_records": 0,
    "erasure_requests_processed": 0,
    "data_residency_violations": len(residency_issues),
    "last_compliance_check": datetime.now().isoformat()
}

# Calculate metrics from actual data
for table in gdpr_tables:
    try:
        df = spark.table(table)
        
        if "region" in df.columns:
            gdpr_customers = df.filter(F.col("region").isin(["EU", "UK"])).select("customer_id").distinct().count()
            compliance_metrics["total_gdpr_customers"] += gdpr_customers
            
    except Exception as e:
        print(f"Error calculating metrics for {table}: {e}")

# Get consent metrics
try:
    consent_df = spark.table("gdpr.customer_consent")
    compliance_metrics["customers_with_consent"] = consent_df.filter(F.col("consent_given") == True).count()
except:
    pass

# Save compliance metrics
compliance_df = spark.createDataFrame([compliance_metrics])
(compliance_df
    .withColumn("report_date", F.to_date(F.lit(execution_date)))
    .write
    .format("delta")
    .mode("append")
    .partitionBy("report_date")
    .saveAsTable("gdpr.compliance_metrics"))

print("=== GDPR Compliance Summary ===")
for metric, value in compliance_metrics.items():
    print(f"{metric}: {value}")

# COMMAND ----------

# MAGIC %md
# MAGIC ## 8. Data Subject Rights Management
# MAGIC Track and respond to GDPR data subject requests

# COMMAND ----------

def generate_data_subject_report(customer_id):
    """
    Generate report of all personal data for a customer
    GDPR Article 15: Right of access
    """
    
    print(f"Generating data subject report for: {customer_id}")
    
    customer_data_summary = {}
    
    for table in gdpr_tables:
        try:
            df = spark.table(table)
            
            if "customer_id" in df.columns:
                customer_records = df.filter(F.col("customer_id") == customer_id)
                record_count = customer_records.count()
                
                if record_count > 0:
                    # Get column names and sample data
                    columns = customer_records.columns
                    sample_record = customer_records.first()
                    
                    customer_data_summary[table] = {
                        "record_count": record_count,
                        "columns": columns,
                        "sample_data": sample_record.asDict() if sample_record else None
                    }
                    
                    print(f"  {table}: {record_count} records found")
                    
        except Exception as e:
            print(f"  Error accessing {table}: {e}")
    
    return customer_data_summary

# Example: Generate report for a customer
sample_report = generate_data_subject_report("CUST_001")

# COMMAND ----------

print("=== GDPR Compliance Processing Complete ===")
print(f"Processed compliance for {compliance_metrics['total_gdpr_customers']} GDPR-applicable customers")
print(f"Data residency violations: {compliance_metrics['data_residency_violations']}")
print(f"Compliance check timestamp: {compliance_metrics['last_compliance_check']}")

# Log completion to audit trail
audit_record = {
    "process_name": "gdpr_compliance_check",
    "execution_date": execution_date,
    "completion_timestamp": datetime.now().isoformat(),
    "metrics": compliance_metrics,
    "status": "completed"
}

spark.createDataFrame([audit_record]).write.format("delta").mode("append").saveAsTable("audit.gdpr_processing_log")
