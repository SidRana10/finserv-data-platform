"""
Databricks-Based Credit Assessment Pipeline

The 5 most common data ingestion patterns for financial credit checking:
1. Real-time Credit Bureau APIs (Experian, Equifax, TransUnion)
2. SFTP Batch Files from financial institutions  
3. ODBC Database connections to core banking systems
4. File Upload processing (CSV/Excel)
5. Open Banking APIs (Plaid, Yodlee) for account verification

Includes geographic location data and GDPR compliance requirements.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.databricks.operators.databricks import DatabricksSubmitRunOperator
from airflow.providers.sftp.operators.sftp import SFTPOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.sensors.filesystem import FileSensor
from airflow.sensors.s3_key_sensor import S3KeySensor
from airflow.utils.task_group import TaskGroup
from airflow.models import Variable

# DAG configuration
default_args = {
    'owner': 'credit-risk-team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email': ['credit-team@bank.com']
}

dag = DAG(
    'databricks_credit_assessment_pipeline',
    default_args=default_args,
    description='Credit Assessment Pipeline with 5 Most Common Data Sources + GDPR',
    schedule_interval='0 */2 * * *',  # Every 2 hours for real-time credit decisions
    catchup=False,
    max_active_runs=1,
    tags=['databricks', 'credit-assessment', 'gdpr', 'real-time']
)

# Databricks cluster configuration (most common setup for financial services)
databricks_cluster_config = {
    "spark_version": "13.3.x-scala2.12",
    "node_type_id": "i3.xlarge",  # Common choice for financial workloads
    "driver_node_type_id": "i3.xlarge",
    "num_workers": 2,
    "cluster_log_conf": {
        "s3": {
            "destination": "s3://financial-data-lake/logs/",
            "region": "us-east-1"
        }
    },
    "spark_conf": {
        "spark.databricks.delta.preview.enabled": "true",
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "true"
    },
    "aws_attributes": {
        "zone_id": "us-east-1a",
        "instance_profile_arn": "arn:aws:iam::123456789:instance-profile/databricks-role"
    },
    "enable_elastic_disk": True,
    "data_security_mode": "SINGLE_USER"  # Required for financial compliance
}

start = DummyOperator(task_id='start_credit_pipeline', dag=dag)

# ============================================================================
# PATTERN 1: REAL-TIME CREDIT BUREAU APIs (Most Common for Instant Decisions)
# ============================================================================

def call_credit_bureau_apis():
    """
    Most common pattern: Real-time API calls to major credit bureaus
    Used for instant credit decisions (credit cards, loans, etc.)
    """
    import requests
    import json
    from datetime import datetime
    
    # Most common credit bureaus in different regions
    credit_bureaus = {
        'US': ['experian', 'equifax', 'transunion'],
        'UK': ['experian_uk', 'equifax_uk', 'callcredit'],
        'EU': ['schufa', 'experian_eu', 'crif'],
        'CA': ['equifax_ca', 'transunion_ca']
    }
    
    results = []
    
    for region, bureaus in credit_bureaus.items():
        for bureau in bureaus:
            print(f"Calling {bureau} API for region {region}")
            
            # Mock API call structure (real implementation would vary by bureau)
            mock_response = {
                'bureau': bureau,
                'region': region,
                'timestamp': datetime.now().isoformat(),
                'credit_score': 650 + (hash(bureau) % 200),
                'risk_grade': 'B',
                'tradelines_count': 5 + (hash(bureau) % 15),
                'total_debt': 25000 + (hash(bureau) % 50000),
                'payment_history_score': 80 + (hash(bureau) % 20),
                'credit_utilization': 0.3 + (hash(bureau) % 70) / 100,
                'gdpr_consent_timestamp': datetime.now().isoformat(),
                'data_retention_period_days': 365  # GDPR requirement
            }
            results.append(mock_response)
    
    # Save to Databricks Delta Lake (most common pattern)
    print(f"Saving {len(results)} credit bureau responses to Delta Lake")
    return results

with TaskGroup('real_time_credit_apis', dag=dag) as api_group:
    
    # Credit Bureau API calls (Pattern #1 - Most Common)
    credit_api_calls = PythonOperator(
        task_id='call_credit_bureau_apis',
        python_callable=call_credit_bureau_apis,
    )
    
    # Process API responses in Databricks
    process_credit_api_data = DatabricksSubmitRunOperator(
        task_id='process_credit_api_responses',
        databricks_conn_id='databricks_default',
        new_cluster=databricks_cluster_config,
        notebook_task={
            "notebook_path": "/credit_risk/process_credit_api_data",
            "base_parameters": {
                "execution_date": "{{ ds }}",
                "source": "credit_bureau_apis"
            }
        }
    )

# ============================================================================
# PATTERN 2: SFTP BATCH FILES (Most Common for Bulk Processing)
# ============================================================================

with TaskGroup('sftp_batch_files', dag=dag) as sftp_group:
    
    # SFTP file transfer from credit bureaus (Pattern #2 - Very Common)
    download_credit_files = SFTPOperator(
        task_id='download_experian_batch_file',
        ssh_conn_id='experian_sftp',
        remote_filepath='/outbound/credit_data_{{ ds }}.csv.gpg',
        local_filepath='/tmp/experian_{{ ds }}.csv.gpg',
        operation='get'
    )
    
    # Decrypt and validate files (common security pattern)
    decrypt_credit_files = BashOperator(
        task_id='decrypt_credit_files',
        bash_command="""
        # Common pattern: GPG decryption for sensitive financial data
        gpg --decrypt /tmp/experian_{{ ds }}.csv.gpg > /tmp/experian_{{ ds }}.csv
        
        # Upload to S3 for Databricks processing
        aws s3 cp /tmp/experian_{{ ds }}.csv s3://financial-data-lake/raw/credit_bureau/experian/{{ ds }}/
        """
    )
    
    # Process batch files in Databricks
    process_batch_files = DatabricksSubmitRunOperator(
        task_id='process_sftp_batch_files',
        databricks_conn_id='databricks_default',
        new_cluster=databricks_cluster_config,
        notebook_task={
            "notebook_path": "/credit_risk/process_batch_files",
            "base_parameters": {
                "execution_date": "{{ ds }}",
                "source": "sftp_batch",
                "file_path": "s3://financial-data-lake/raw/credit_bureau/experian/{{ ds }}/"
            }
        }
    )

# ============================================================================
# PATTERN 3: ODBC DATABASE CONNECTIONS (Most Common for Internal Data)
# ============================================================================

def extract_core_banking_data():
    """
    Pattern #3: Direct database connections to core banking systems
    Most common for internal customer and account data
    """
    import pyodbc
    import pandas as pd
    
    # Common databases in financial institutions
    databases = {
        'core_banking': 'Oracle 19c',  # Most common
        'card_processing': 'DB2',      # Common for legacy systems  
        'loan_origination': 'SQL Server',  # Common for newer systems
        'fraud_detection': 'PostgreSQL'    # Common for analytics
    }
    
    print("Extracting data from core banking systems via ODBC")
    
    # Mock database extraction
    mock_customer_data = []
    for i in range(1000):  # Simulate customer records
        customer = {
            'customer_id': f"CUST_{i:06d}",
            'account_opening_date': '2020-01-01',
            'customer_since_days': 1000 + (i % 2000),
            'primary_account_balance': 5000 + (i % 50000),
            'total_relationship_value': 10000 + (i % 100000),
            'product_count': 1 + (i % 8),
            'branch_code': f"BR_{(i % 50):03d}",
            'customer_segment': ['retail', 'business', 'private'][i % 3],
            'geographic_region': ['US-EAST', 'US-WEST', 'EU', 'APAC'][i % 4],
            'gdpr_applicable': i % 4 == 2,  # EU customers subject to GDPR
            'data_processing_consent': True,
            'consent_date': '2024-01-01'
        }
        mock_customer_data.append(customer)
    
    print(f"Extracted {len(mock_customer_data)} customer records from core banking")
    return mock_customer_data

with TaskGroup('odbc_database_connections', dag=dag) as odbc_group:
    
    # Extract from core banking via ODBC (Pattern #3)
    extract_banking_data = PythonOperator(
        task_id='extract_core_banking_odbc',
        python_callable=extract_core_banking_data,
    )
    
    # Process database extracts in Databricks
    process_banking_data = DatabricksSubmitRunOperator(
        task_id='process_banking_database_data',
        databricks_conn_id='databricks_default',
        new_cluster=databricks_cluster_config,
        notebook_task={
            "notebook_path": "/credit_risk/process_banking_data",
            "base_parameters": {
                "execution_date": "{{ ds }}",
                "source": "core_banking_odbc"
            }
        }
    )

# ============================================================================
# PATTERN 4: FILE UPLOAD PROCESSING (Most Common for Manual/Ad-hoc Data)
# ============================================================================

with TaskGroup('file_upload_processing', dag=dag) as upload_group:
    
    # Sensor for uploaded files (Pattern #4 - Common for manual data)
    wait_for_uploaded_files = FileSensor(
        task_id='wait_for_csv_uploads',
        filepath='/uploads/credit_data/',
        fs_conn_id='local_filesystem',
        poke_interval=300,  # Check every 5 minutes
        timeout=1800  # 30 minute timeout
    )
    
    # Validate uploaded files
    validate_uploaded_files = BashOperator(
        task_id='validate_csv_uploads',
        bash_command="""
        # Common validation patterns for uploaded files
        python /opt/airflow/scripts/validate_uploaded_files.py \
            --input-dir /uploads/credit_data/ \
            --output-dir s3://financial-data-lake/raw/manual_uploads/{{ ds }}/ \
            --validation-rules /opt/airflow/config/upload_validation_rules.json
        """
    )
    
    # Process uploaded files in Databricks
    process_uploads = DatabricksSubmitRunOperator(
        task_id='process_uploaded_files',
        databricks_conn_id='databricks_default',
        new_cluster=databricks_cluster_config,
        notebook_task={
            "notebook_path": "/credit_risk/process_manual_uploads",
            "base_parameters": {
                "execution_date": "{{ ds }}",
                "source": "manual_uploads",
                "input_path": "s3://financial-data-lake/raw/manual_uploads/{{ ds }}/"
            }
        }
    )

# ============================================================================
# PATTERN 5: OPEN BANKING APIs (Trending for Account Verification)
# ============================================================================

def call_open_banking_apis():
    """
    Pattern #5: Open Banking APIs for account verification
    Trending approach using Plaid, Yodlee, TrueLayer
    """
    import requests
    
    # Most popular Open Banking providers by region
    open_banking_providers = {
        'US': ['plaid', 'yodlee', 'mx'],
        'UK': ['truelayer', 'yapily', 'open_banking_uk'],
        'EU': ['saltedge', 'nordigen', 'yapily_eu'],
        'AU': ['basiq', 'frollo', 'illion']
    }
    
    results = []
    
    for region, providers in open_banking_providers.items():
        for provider in providers:
            print(f"Calling {provider} Open Banking API for region {region}")
            
            # Mock Open Banking response
            mock_response = {
                'provider': provider,
                'region': region,
                'customer_id': f"OB_{hash(provider) % 100000}",
                'account_verification_status': 'verified',
                'account_balance': 5000 + (hash(provider) % 20000),
                'average_monthly_income': 4000 + (hash(provider) % 6000),
                'transaction_count_90d': 50 + (hash(provider) % 200),
                'overdraft_incidents_12m': hash(provider) % 5,
                'direct_debits_count': hash(provider) % 15,
                'savings_account_balance': 2000 + (hash(provider) % 50000),
                'consent_id': f"consent_{hash(provider)}",
                'consent_expires': '2024-12-31',
                'data_categories_consented': ['accounts', 'transactions', 'balances'],
                'gdpr_compliant': region in ['UK', 'EU'],
                'geographic_location': region
            }
            results.append(mock_response)
    
    print(f"Retrieved {len(results)} Open Banking responses")
    return results

with TaskGroup('open_banking_apis', dag=dag) as open_banking_group:
    
    # Open Banking API calls (Pattern #5 - Trending)
    open_banking_calls = PythonOperator(
        task_id='call_open_banking_apis',
        python_callable=call_open_banking_apis,
    )
    
    # Process Open Banking data
    process_open_banking = DatabricksSubmitRunOperator(
        task_id='process_open_banking_data',
        databricks_conn_id='databricks_default',
        new_cluster=databricks_cluster_config,
        notebook_task={
            "notebook_path": "/credit_risk/process_open_banking_data",
            "base_parameters": {
                "execution_date": "{{ ds }}",
                "source": "open_banking_apis"
            }
        }
    )

# ============================================================================
# GEOGRAPHIC LOCATION & GDPR PROCESSING
# ============================================================================

with TaskGroup('geographic_gdpr_processing', dag=dag) as geo_gdpr_group:
    
    # Geographic enrichment (common for risk assessment)
    geographic_enrichment = DatabricksSubmitRunOperator(
        task_id='enrich_geographic_data',
        databricks_conn_id='databricks_default',
        new_cluster=databricks_cluster_config,
        notebook_task={
            "notebook_path": "/credit_risk/geographic_enrichment",
            "base_parameters": {
                "execution_date": "{{ ds }}",
                "geocoding_service": "google_maps_api"
            }
        }
    )
    
    # GDPR compliance processing
    gdpr_compliance_check = DatabricksSubmitRunOperator(
        task_id='gdpr_compliance_processing',
        databricks_conn_id='databricks_default',
        new_cluster=databricks_cluster_config,
        notebook_task={
            "notebook_path": "/credit_risk/gdpr_compliance",
            "base_parameters": {
                "execution_date": "{{ ds }}",
                "retention_policy_days": "365",
                "anonymization_required": "true"
            }
        }
    )

# ============================================================================
# CREDIT RISK MODELING IN DATABRICKS
# ============================================================================

with TaskGroup('credit_risk_modeling', dag=dag) as modeling_group:
    
    # Feature engineering
    feature_engineering = DatabricksSubmitRunOperator(
        task_id='credit_feature_engineering',
        databricks_conn_id='databricks_default',
        new_cluster=databricks_cluster_config,
        notebook_task={
            "notebook_path": "/credit_risk/feature_engineering",
            "base_parameters": {
                "execution_date": "{{ ds }}",
                "feature_store_database": "credit_features"
            }
        }
    )
    
    # Model training (using Databricks MLflow)
    model_training = DatabricksSubmitRunOperator(
        task_id='train_credit_risk_model',
        databricks_conn_id='databricks_default',
        new_cluster=databricks_cluster_config,
        notebook_task={
            "notebook_path": "/credit_risk/model_training",
            "base_parameters": {
                "execution_date": "{{ ds }}",
                "model_type": "xgboost",
                "mlflow_experiment": "/credit_risk/experiments"
            }
        }
    )
    
    # Batch scoring
    batch_scoring = DatabricksSubmitRunOperator(
        task_id='batch_credit_scoring',
        databricks_conn_id='databricks_default',
        new_cluster=databricks_cluster_config,
        notebook_task={
            "notebook_path": "/credit_risk/batch_scoring",
            "base_parameters": {
                "execution_date": "{{ ds }}",
                "model_stage": "Production",
                "output_table": "credit_risk.customer_scores"
            }
        }
    )

# ============================================================================
# REGULATORY REPORTING & COMPLIANCE
# ============================================================================

with TaskGroup('regulatory_compliance', dag=dag) as compliance_group:
    
    # Generate regulatory reports
    regulatory_reporting = DatabricksSubmitRunOperator(
        task_id='generate_regulatory_reports',
        databricks_conn_id='databricks_default',
        new_cluster=databricks_cluster_config,
        notebook_task={
            "notebook_path": "/credit_risk/regulatory_reporting",
            "base_parameters": {
                "execution_date": "{{ ds }}",
                "report_types": "basel_iii,ccar,gdpr_data_inventory"
            }
        }
    )
    
    # Data lineage tracking
    data_lineage_update = DatabricksSubmitRunOperator(
        task_id='update_data_lineage',
        databricks_conn_id='databricks_default',
        new_cluster=databricks_cluster_config,
        notebook_task={
            "notebook_path": "/credit_risk/data_lineage",
            "base_parameters": {
                "execution_date": "{{ ds }}",
                "pipeline_run_id": "{{ run_id }}"
            }
        }
    )

end = DummyOperator(task_id='pipeline_complete', dag=dag)

# ============================================================================
# TASK DEPENDENCIES
# ============================================================================

# All 5 data ingestion patterns run in parallel (most common approach)
start >> [api_group, sftp_group, odbc_group, upload_group, open_banking_group]

# Each ingestion group has internal dependencies
api_group.credit_api_calls >> api_group.process_credit_api_data
sftp_group.download_credit_files >> sftp_group.decrypt_credit_files >> sftp_group.process_batch_files
odbc_group.extract_banking_data >> odbc_group.process_banking_data
upload_group.wait_for_uploaded_files >> upload_group.validate_uploaded_files >> upload_group.process_uploads
open_banking_group.open_banking_calls >> open_banking_group.process_open_banking

# After all data is ingested, process geography and GDPR
[api_group, sftp_group, odbc_group, upload_group, open_banking_group] >> geo_gdpr_group

# Then run modeling
geo_gdpr_group >> modeling_group

# Feature engineering must complete before model training and scoring
modeling_group.feature_engineering >> [modeling_group.model_training, modeling_group.batch_scoring]

# Finally, compliance and reporting
modeling_group >> compliance_group >> end
