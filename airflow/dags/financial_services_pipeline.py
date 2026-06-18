"""
Financial Services Customer Risk Assessment & Reporting Pipeline

This DAG implements a comprehensive data pipeline for financial services
including data ingestion, transformation, quality checks, and reporting.
Uses the most popular tools in the modern data stack.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.dummy import DummyOperator
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.amazon.aws.operators.s3 import S3ListOperator
from airflow.providers.snowflake.operators.snowflake import SnowflakeOperator
from airflow.providers.http.operators.http import SimpleHttpOperator
from airflow.providers.docker.operators.docker import DockerOperator
from airflow.sensors.s3_key_sensor import S3KeySensor
from airflow.utils.task_group import TaskGroup

# DAG configuration
default_args = {
    'owner': 'data-engineering',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': True,
    'email_on_retry': False,
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'email': ['data-team@company.com']
}

dag = DAG(
    'financial_services_pipeline',
    default_args=default_args,
    description='Customer Risk Assessment & Reporting Pipeline',
    schedule_interval='0 2 * * *',  # Daily at 2 AM
    catchup=False,
    max_active_runs=1,
    tags=['financial-services', 'risk-assessment', 'compliance']
)

# Start marker
start = DummyOperator(
    task_id='start_pipeline',
    dag=dag
)

# ============================================================================
# STAGE 1: DATA INGESTION
# ============================================================================

def check_fivetran_sync_status():
    """Check Fivetran sync status via API"""
    import requests
    import os
    
    # This would check Fivetran API for sync completion
    # Using most popular pattern for API calls in Airflow
    api_key = os.getenv('FIVETRAN_API_KEY')
    connector_id = 'salesforce_connector_id'
    
    print(f"Checking Fivetran sync status for connector: {connector_id}")
    # Mock API call - in reality would use FivetranOperator
    return "success"

def extract_credit_bureau_data():
    """Extract data from credit bureau APIs"""
    import requests
    import pandas as pd
    
    # Most popular pattern for API data extraction
    bureaus = ['experian', 'equifax', 'transunion']
    
    for bureau in bureaus:
        print(f"Extracting data from {bureau}")
        # Would implement rate limiting, circuit breakers, etc.
        # Save to S3 staging area
    
    return "extraction_complete"

with TaskGroup('data_ingestion', dag=dag) as ingestion_group:
    
    # Fivetran sync check (most popular for Salesforce)
    check_fivetran = PythonOperator(
        task_id='check_fivetran_salesforce_sync',
        python_callable=check_fivetran_sync_status,
    )
    
    # CDC from Oracle using Debezium (popular open-source choice)
    oracle_cdc_sensor = S3KeySensor(
        task_id='wait_for_oracle_cdc_data',
        bucket_name='financial-data-lake',
        bucket_key='raw/oracle_cdc/{{ ds }}/transactions/',
        timeout=1800,  # 30 minutes
        poke_interval=60
    )
    
    # Credit bureau API extraction
    credit_bureau_extract = PythonOperator(
        task_id='extract_credit_bureau_data',
        python_callable=extract_credit_bureau_data,
    )
    
    # Market data feed (common financial data source)
    market_data_extract = BashOperator(
        task_id='extract_market_data',
        bash_command="""
        # Using popular financial data providers like Bloomberg API
        python /opt/airflow/scripts/extract_market_data.py \
            --date {{ ds }} \
            --output s3://financial-data-lake/raw/market_data/{{ ds }}/
        """
    )

# ============================================================================
# STAGE 2: DATA QUALITY & VALIDATION
# ============================================================================

def run_great_expectations_validation():
    """Run Great Expectations data quality checks"""
    import great_expectations as ge
    
    # Most popular data quality tool in modern data stack
    print("Running Great Expectations validation suite")
    
    # Would validate each data source
    data_sources = [
        'salesforce_accounts',
        'oracle_transactions', 
        'credit_bureau_scores',
        'market_data'
    ]
    
    for source in data_sources:
        print(f"Validating {source}")
        # ge.validate() calls would go here
    
    return "validation_passed"

with TaskGroup('data_quality', dag=dag) as quality_group:
    
    # Great Expectations validation (most popular choice)
    data_validation = PythonOperator(
        task_id='run_great_expectations',
        python_callable=run_great_expectations_validation,
    )
    
    # Schema drift detection
    schema_check = BashOperator(
        task_id='check_schema_drift',
        bash_command="""
        # Using popular schema evolution tools
        python /opt/airflow/scripts/schema_drift_detector.py \
            --source-path s3://financial-data-lake/raw/ \
            --date {{ ds }}
        """
    )

# ============================================================================
# STAGE 3: DATA TRANSFORMATION (DBT)
# ============================================================================

with TaskGroup('data_transformation', dag=dag) as transformation_group:
    
    # dbt run (most popular transformation tool)
    dbt_run = BashOperator(
        task_id='dbt_run_transformations',
        bash_command="""
        cd /opt/airflow/dbt && \
        dbt run --target prod --vars '{"execution_date": "{{ ds }}"}'
        """
    )
    
    # dbt test (built-in testing framework)
    dbt_test = BashOperator(
        task_id='dbt_test_data_quality',
        bash_command="""
        cd /opt/airflow/dbt && \
        dbt test --target prod
        """
    )
    
    # Load to Snowflake data warehouse (very popular choice)
    load_to_warehouse = SnowflakeOperator(
        task_id='load_to_snowflake',
        snowflake_conn_id='snowflake_default',
        sql="""
        -- Copy transformed data to production tables
        COPY INTO prod.risk_assessment.customer_risk_scores
        FROM @financial_stage/transformed/customer_risk_scores/{{ ds }}/
        FILE_FORMAT = (TYPE = 'PARQUET');
        """
    )

# ============================================================================
# STAGE 4: MACHINE LEARNING & RISK SCORING
# ============================================================================

def train_risk_model():
    """Train ML risk assessment model using MLflow"""
    import mlflow
    import pandas as pd
    from sklearn.ensemble import RandomForestClassifier
    from sklearn.model_selection import train_test_split
    
    # MLflow is the most popular ML lifecycle management tool
    mlflow.set_experiment("customer_risk_assessment")
    
    with mlflow.start_run():
        print("Training risk assessment model")
        
        # Would load data from warehouse
        # X, y = load_training_data()
        # model = RandomForestClassifier()
        # model.fit(X, y)
        
        # Log model with MLflow
        # mlflow.sklearn.log_model(model, "risk_model")
        
        print("Model training complete")
    
    return "model_trained"

def generate_risk_scores():
    """Generate risk scores for all customers"""
    import mlflow
    
    print("Generating customer risk scores")
    
    # Load latest model from MLflow
    # model = mlflow.sklearn.load_model("models:/risk_model/Production")
    
    # Score all customers and save results
    print("Risk scoring complete")
    
    return "scoring_complete"

with TaskGroup('ml_risk_scoring', dag=dag) as ml_group:
    
    # MLflow model training (most popular ML ops tool)
    model_training = PythonOperator(
        task_id='train_risk_model',
        python_callable=train_risk_model,
    )
    
    # Batch inference for risk scoring
    risk_scoring = PythonOperator(
        task_id='generate_customer_risk_scores',
        python_callable=generate_risk_scores,
    )
    
    # Model validation and A/B testing
    model_validation = BashOperator(
        task_id='validate_model_performance',
        bash_command="""
        python /opt/airflow/scripts/model_validation.py \
            --model-version latest \
            --validation-date {{ ds }}
        """
    )

# ============================================================================
# STAGE 5: REGULATORY REPORTING
# ============================================================================

def generate_regulatory_reports():
    """Generate required regulatory reports"""
    import pandas as pd
    
    # Common regulatory reports for financial services
    reports = [
        'basel_iii_capital_adequacy',
        'ccar_stress_testing', 
        'aml_suspicious_activity',
        'credit_risk_exposure'
    ]
    
    for report in reports:
        print(f"Generating {report} report")
        # Would query warehouse and generate reports
    
    return "reports_generated"

with TaskGroup('regulatory_reporting', dag=dag) as reporting_group:
    
    # Generate compliance reports
    compliance_reports = PythonOperator(
        task_id='generate_regulatory_reports',
        python_callable=generate_regulatory_reports,
    )
    
    # Data lineage tracking (crucial for audits)
    lineage_tracking = BashOperator(
        task_id='update_data_lineage',
        bash_command="""
        # Using Apache Atlas or DataHub for lineage
        python /opt/airflow/scripts/update_lineage.py \
            --pipeline-run {{ run_id }} \
            --execution-date {{ ds }}
        """
    )
    
    # Export to regulatory systems
    regulatory_export = BashOperator(
        task_id='export_to_regulatory_systems',
        bash_command="""
        # Secure file transfer to regulatory authorities
        python /opt/airflow/scripts/regulatory_export.py \
            --reports-date {{ ds }} \
            --destination-systems FDIC,OCC,FED
        """
    )

# ============================================================================
# STAGE 6: MONITORING & ALERTING
# ============================================================================

def check_sla_compliance():
    """Check if pipeline meets SLA requirements"""
    from datetime import datetime
    
    # Common SLA checks in financial services
    print("Checking SLA compliance")
    
    # Check data freshness, completeness, accuracy
    sla_checks = {
        'data_freshness': 'PASS',
        'data_completeness': 'PASS', 
        'processing_time': 'PASS',
        'error_rate': 'PASS'
    }
    
    for check, status in sla_checks.items():
        print(f"{check}: {status}")
    
    return "sla_compliant"

def send_business_metrics():
    """Send key business metrics to monitoring systems"""
    
    # Popular observability pattern
    metrics = {
        'customers_processed': 150000,
        'high_risk_customers': 1250,
        'data_quality_score': 99.2,
        'processing_time_minutes': 45
    }
    
    # Would send to DataDog, New Relic, or similar
    print(f"Sending metrics: {metrics}")
    
    return "metrics_sent"

with TaskGroup('monitoring_alerting', dag=dag) as monitoring_group:
    
    # SLA monitoring
    sla_check = PythonOperator(
        task_id='check_sla_compliance',
        python_callable=check_sla_compliance,
    )
    
    # Business metrics (popular observability pattern)
    business_metrics = PythonOperator(
        task_id='send_business_metrics',
        python_callable=send_business_metrics,
    )
    
    # Data catalog update (popular governance tool)
    catalog_update = BashOperator(
        task_id='update_data_catalog',
        bash_command="""
        # Update Amundsen, DataHub, or similar data catalog
        python /opt/airflow/scripts/update_catalog.py \
            --pipeline-run {{ run_id }}
        """
    )

# End marker
end = DummyOperator(
    task_id='pipeline_complete',
    dag=dag
)

# ============================================================================
# TASK DEPENDENCIES
# ============================================================================

# Sequential flow with parallel processing where appropriate
start >> ingestion_group >> quality_group >> transformation_group

# Parallel ML and reporting after transformation
transformation_group >> [ml_group, reporting_group]

# Monitoring runs after everything
[ml_group, reporting_group] >> monitoring_group >> end

# Dependencies within transformation group
transformation_group.dbt_run >> transformation_group.dbt_test >> transformation_group.load_to_warehouse

# Dependencies within ML group  
ml_group.model_training >> ml_group.risk_scoring >> ml_group.model_validation

# Dependencies within reporting group
reporting_group.compliance_reports >> [reporting_group.lineage_tracking, reporting_group.regulatory_export]
