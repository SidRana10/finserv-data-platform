#!/usr/bin/env python3
"""
DataDog Dashboard Setup for Financial Data Pipeline
Most popular monitoring platform for data pipelines
"""

import os
from datadog_api_client import ApiClient, Configuration
from datadog_api_client.v1.api.dashboards_api import DashboardsApi
from datadog_api_client.v1.model.dashboard import Dashboard
from datadog_api_client.v1.model.dashboard_layout_type import DashboardLayoutType
from datadog_api_client.v1.model.widget import Widget
from datadog_api_client.v1.model.widget_definition import WidgetDefinition
from datadog_api_client.v1.model.timeseries_widget_definition import TimeseriesWidgetDefinition
from datadog_api_client.v1.model.widget_time import WidgetTime
from datadog_api_client.v1.model.widget_layout import WidgetLayout


class DataPipelineMonitoring:
    """
    Most common monitoring patterns for financial data pipelines
    """
    
    def __init__(self):
        # Configure DataDog client
        configuration = Configuration()
        configuration.api_key["apiKeyAuth"] = os.getenv("DATADOG_API_KEY")
        configuration.app_key["appKeyAuth"] = os.getenv("DATADOG_APP_KEY")
        
        self.api_client = ApiClient(configuration)
        self.dashboards_api = DashboardsApi(self.api_client)
    
    def create_pipeline_overview_dashboard(self):
        """
        Create main pipeline overview dashboard
        Most common high-level metrics for data pipelines
        """
        
        dashboard_body = Dashboard(
            title="Financial Data Pipeline - Overview",
            description="Main dashboard for monitoring financial data pipeline health and performance",
            layout_type=DashboardLayoutType.ORDERED,
            widgets=[
                # Pipeline Success Rate (Most Important Metric)
                Widget(
                    definition=WidgetDefinition(
                        title="Pipeline Success Rate",
                        type="timeseries",
                        requests=[{
                            "q": "sum:airflow.dag_run.success{dag_id:databricks_credit_assessment_pipeline}.as_count()",
                            "display_type": "line",
                            "style": {"palette": "dog_classic"}
                        }],
                        time=WidgetTime(live_span="4h")
                    ),
                    layout=WidgetLayout(x=0, y=0, width=6, height=3)
                ),
                
                # Data Processing Volume (Key Business Metric)
                Widget(
                    definition=WidgetDefinition(
                        title="Records Processed per Hour", 
                        type="timeseries",
                        requests=[{
                            "q": "sum:financial.pipeline.records_processed{*}.as_count()",
                            "display_type": "bars",
                            "style": {"palette": "cool"}
                        }],
                        time=WidgetTime(live_span="24h")
                    ),
                    layout=WidgetLayout(x=6, y=0, width=6, height=3)
                ),
                
                # Data Quality Score (Critical for Financial Services)
                Widget(
                    definition=WidgetDefinition(
                        title="Data Quality Score",
                        type="timeseries", 
                        requests=[{
                            "q": "avg:financial.data_quality.score{*}",
                            "display_type": "line",
                            "style": {"palette": "green"}
                        }],
                        time=WidgetTime(live_span="24h")
                    ),
                    layout=WidgetLayout(x=0, y=3, width=6, height=3)
                ),
                
                # API Response Times (Real-time Credit Checks)
                Widget(
                    definition=WidgetDefinition(
                        title="Credit Bureau API Response Times",
                        type="timeseries",
                        requests=[{
                            "q": "avg:financial.api.response_time{service:credit_bureau} by {bureau}",
                            "display_type": "line",
                            "style": {"palette": "orange"}
                        }],
                        time=WidgetTime(live_span="4h")
                    ),
                    layout=WidgetLayout(x=6, y=3, width=6, height=3)
                ),
                
                # GDPR Compliance Metrics (Required for EU)
                Widget(
                    definition=WidgetDefinition(
                        title="GDPR Compliance Status",
                        type="timeseries",
                        requests=[{
                            "q": "avg:financial.gdpr.compliance_score{*}",
                            "display_type": "line",
                            "style": {"palette": "purple"}
                        }],
                        time=WidgetTime(live_span="24h")
                    ),
                    layout=WidgetLayout(x=0, y=6, width=6, height=3)
                ),
                
                # Error Rate by Source (Most Common Debug Metric)
                Widget(
                    definition=WidgetDefinition(
                        title="Error Rate by Data Source",
                        type="timeseries",
                        requests=[{
                            "q": "sum:financial.pipeline.errors{*} by {source}.as_rate()",
                            "display_type": "line",
                            "style": {"palette": "red"}
                        }],
                        time=WidgetTime(live_span="24h")
                    ),
                    layout=WidgetLayout(x=6, y=6, width=6, height=3)
                )
            ]
        )
        
        return self.dashboards_api.create_dashboard(body=dashboard_body)
    
    def create_airflow_monitoring_dashboard(self):
        """
        Airflow-specific monitoring dashboard
        Most common Airflow metrics for production monitoring
        """
        
        dashboard_body = Dashboard(
            title="Financial Data Pipeline - Airflow Monitoring",
            description="Detailed Airflow monitoring for task execution and performance",
            layout_type=DashboardLayoutType.ORDERED,
            widgets=[
                # DAG Success/Failure Rate (Most Critical Airflow Metric)
                Widget(
                    definition=WidgetDefinition(
                        title="DAG Success vs Failure Rate",
                        type="timeseries",
                        requests=[
                            {
                                "q": "sum:airflow.dag_run.success{*}.as_count()",
                                "display_type": "bars",
                                "style": {"palette": "green"}
                            },
                            {
                                "q": "sum:airflow.dag_run.failed{*}.as_count()",
                                "display_type": "bars", 
                                "style": {"palette": "red"}
                            }
                        ],
                        time=WidgetTime(live_span="24h")
                    ),
                    layout=WidgetLayout(x=0, y=0, width=12, height=4)
                ),
                
                # Task Duration by DAG (Performance Monitoring)
                Widget(
                    definition=WidgetDefinition(
                        title="Task Duration by DAG",
                        type="timeseries",
                        requests=[{
                            "q": "avg:airflow.task.duration{*} by {dag_id}",
                            "display_type": "line",
                            "style": {"palette": "cool"}
                        }],
                        time=WidgetTime(live_span="24h")
                    ),
                    layout=WidgetLayout(x=0, y=4, width=6, height=3)
                ),
                
                # Queue Depth (Resource Monitoring)
                Widget(
                    definition=WidgetDefinition(
                        title="Airflow Queue Depth",
                        type="timeseries",
                        requests=[{
                            "q": "avg:airflow.executor.queued_tasks{*}",
                            "display_type": "area",
                            "style": {"palette": "orange"}
                        }],
                        time=WidgetTime(live_span="4h")
                    ),
                    layout=WidgetLayout(x=6, y=4, width=6, height=3)
                ),
                
                # Scheduler Heartbeat (Health Check)
                Widget(
                    definition=WidgetDefinition(
                        title="Scheduler Heartbeat",
                        type="timeseries",
                        requests=[{
                            "q": "avg:airflow.scheduler.heartbeat{*}",
                            "display_type": "line",
                            "style": {"palette": "purple"}
                        }],
                        time=WidgetTime(live_span="1h")
                    ),
                    layout=WidgetLayout(x=0, y=7, width=6, height=3)
                ),
                
                # Worker Load (Resource Utilization)
                Widget(
                    definition=WidgetDefinition(
                        title="Worker CPU Utilization", 
                        type="timeseries",
                        requests=[{
                            "q": "avg:system.cpu.user{service:airflow-worker}",
                            "display_type": "line",
                            "style": {"palette": "red"}
                        }],
                        time=WidgetTime(live_span="4h")
                    ),
                    layout=WidgetLayout(x=6, y=7, width=6, height=3)
                )
            ]
        )
        
        return self.dashboards_api.create_dashboard(body=dashboard_body)
    
    def create_databricks_monitoring_dashboard(self):
        """
        Databricks-specific monitoring dashboard
        Most common Databricks metrics for data processing
        """
        
        dashboard_body = Dashboard(
            title="Financial Data Pipeline - Databricks Monitoring",
            description="Databricks cluster and job monitoring for data processing",
            layout_type=DashboardLayoutType.ORDERED,
            widgets=[
                # Cluster Utilization (Most Important Databricks Metric)
                Widget(
                    definition=WidgetDefinition(
                        title="Cluster CPU Utilization",
                        type="timeseries",
                        requests=[{
                            "q": "avg:databricks.cluster.cpu_utilization{cluster_name:financial-pipeline-cluster}",
                            "display_type": "line",
                            "style": {"palette": "green"}
                        }],
                        time=WidgetTime(live_span="4h")
                    ),
                    layout=WidgetLayout(x=0, y=0, width=6, height=3)
                ),
                
                # Job Success Rate (Key Processing Metric)
                Widget(
                    definition=WidgetDefinition(
                        title="Databricks Job Success Rate",
                        type="timeseries",
                        requests=[{
                            "q": "sum:databricks.job.success{*}.as_count()",
                            "display_type": "bars",
                            "style": {"palette": "blue"}
                        }],
                        time=WidgetTime(live_span="24h")
                    ),
                    layout=WidgetLayout(x=6, y=0, width=6, height=3)
                ),
                
                # Memory Usage (Resource Monitoring)
                Widget(
                    definition=WidgetDefinition(
                        title="Cluster Memory Usage",
                        type="timeseries",
                        requests=[{
                            "q": "avg:databricks.cluster.memory_utilization{*}",
                            "display_type": "area",
                            "style": {"palette": "orange"}
                        }],
                        time=WidgetTime(live_span="4h")
                    ),
                    layout=WidgetLayout(x=0, y=3, width=6, height=3)
                ),
                
                # Delta Lake Performance (Storage Metrics)
                Widget(
                    definition=WidgetDefinition(
                        title="Delta Lake Read/Write Throughput",
                        type="timeseries",
                        requests=[
                            {
                                "q": "sum:databricks.delta.reads{*}.as_rate()",
                                "display_type": "line",
                                "style": {"palette": "cool"}
                            },
                            {
                                "q": "sum:databricks.delta.writes{*}.as_rate()",
                                "display_type": "line",
                                "style": {"palette": "warm"}
                            }
                        ],
                        time=WidgetTime(live_span="4h")
                    ),
                    layout=WidgetLayout(x=6, y=3, width=6, height=3)
                )
            ]
        )
        
        return self.dashboards_api.create_dashboard(body=dashboard_body)
    
    def create_business_metrics_dashboard(self):
        """
        Business-specific metrics dashboard
        Most important KPIs for financial data pipeline
        """
        
        dashboard_body = Dashboard(
            title="Financial Data Pipeline - Business Metrics",
            description="Key business metrics and KPIs for financial data processing",
            layout_type=DashboardLayoutType.ORDERED,
            widgets=[
                # Credit Decisions per Hour (Key Business Metric)
                Widget(
                    definition=WidgetDefinition(
                        title="Credit Decisions per Hour",
                        type="timeseries",
                        requests=[{
                            "q": "sum:financial.credit_decisions.count{*}.as_count()",
                            "display_type": "bars",
                            "style": {"palette": "green"}
                        }],
                        time=WidgetTime(live_span="24h")
                    ),
                    layout=WidgetLayout(x=0, y=0, width=6, height=3)
                ),
                
                # Risk Score Distribution (Risk Management)
                Widget(
                    definition=WidgetDefinition(
                        title="Risk Score Distribution",
                        type="distribution",
                        requests=[{
                            "q": "avg:financial.risk_score{*} by {risk_tier}",
                            "style": {"palette": "spectrum"}
                        }],
                        time=WidgetTime(live_span="24h")
                    ),
                    layout=WidgetLayout(x=6, y=0, width=6, height=3)
                ),
                
                # GDPR Requests Processing (Compliance)
                Widget(
                    definition=WidgetDefinition(
                        title="GDPR Requests Processed",
                        type="timeseries",
                        requests=[{
                            "q": "sum:financial.gdpr.requests_processed{*} by {request_type}.as_count()",
                            "display_type": "bars",
                            "style": {"palette": "purple"}
                        }],
                        time=WidgetTime(live_span="7d")
                    ),
                    layout=WidgetLayout(x=0, y=3, width=6, height=3)
                ),
                
                # Data Freshness (SLA Monitoring)
                Widget(
                    definition=WidgetDefinition(
                        title="Data Freshness by Source",
                        type="timeseries",
                        requests=[{
                            "q": "avg:financial.data_freshness.minutes{*} by {source}",
                            "display_type": "line",
                            "style": {"palette": "cool"}
                        }],
                        time=WidgetTime(live_span="24h")
                    ),
                    layout=WidgetLayout(x=6, y=3, width=6, height=3)
                )
            ]
        )
        
        return self.dashboards_api.create_dashboard(body=dashboard_body)


def main():
    """Deploy all monitoring dashboards"""
    
    # Check for required environment variables
    required_vars = ["DATADOG_API_KEY", "DATADOG_APP_KEY"]
    for var in required_vars:
        if not os.getenv(var):
            print(f"Error: {var} environment variable not set")
            return 1
    
    monitoring = DataPipelineMonitoring()
    
    try:
        # Create all dashboards
        print("Creating pipeline overview dashboard...")
        overview_dashboard = monitoring.create_pipeline_overview_dashboard()
        print(f"✓ Created: {overview_dashboard.title}")
        
        print("Creating Airflow monitoring dashboard...")
        airflow_dashboard = monitoring.create_airflow_monitoring_dashboard()
        print(f"✓ Created: {airflow_dashboard.title}")
        
        print("Creating Databricks monitoring dashboard...")
        databricks_dashboard = monitoring.create_databricks_monitoring_dashboard()
        print(f"✓ Created: {databricks_dashboard.title}")
        
        print("Creating business metrics dashboard...")
        business_dashboard = monitoring.create_business_metrics_dashboard()
        print(f"✓ Created: {business_dashboard.title}")
        
        print("\n=== DataDog Dashboards Deployed Successfully ===")
        print(f"Overview Dashboard: {overview_dashboard.url}")
        print(f"Airflow Dashboard: {airflow_dashboard.url}")
        print(f"Databricks Dashboard: {databricks_dashboard.url}")
        print(f"Business Dashboard: {business_dashboard.url}")
        
        return 0
        
    except Exception as e:
        print(f"Error deploying dashboards: {e}")
        return 1


if __name__ == "__main__":
    exit(main())
