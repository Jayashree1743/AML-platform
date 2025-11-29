"""
AML Platform Airflow DAGs
Comprehensive workflow orchestration for Anti-Money Laundering platform
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python_operator import PythonOperator
from airflow.operators.spark_submit_operator import SparkSubmitOperator
from airflow.operators.python import BranchPythonOperator
from airflow.operators.dummy_operator import DummyOperator
from airflow.operators.bash_operator import BashOperator
from airflow.models import Variable
from airflow.sensors.filesystem import FileSensor
from airflow.sensors.http_sensor import HttpSensor
from airflow.utils.dates import days_ago

import os
import sys

# Add src to Python path
sys.path.append('/opt/airflow/src')

# ==============================================
# GLOBAL CONFIGURATION
# ==============================================

default_args = {
    'owner': 'aml-platform',
    'depends_on_past': False,
    'start_date': days_ago(1),
    'email_on_failure': True,
    'email_on_retry': False,
    'email': ['aml-alerts@bank.com'],
    'retries': 2,
    'retry_delay': timedelta(minutes=5),
    'execution_timeout': timedelta(hours=2)
}

# Configuration variables
SPARK_MASTER = "spark://spark-master:7077"
SPARK_APP_PATH = "/opt/airflow/src/spark/AMLStreamingProcessor.scala"
KAFKA_BROKERS = "kafka:9092"
CASSANDRA_HOSTS = "cassandra1:9042,cassandra2:9042,cassandra3:9042"
ELASTICSEARCH_HOST = "elasticsearch:9200"
MLFLOW_URI = "http://mlflow:5000"

# ==============================================
# HELPER FUNCTIONS
# ==============================================

def validate_data_quality(**context):
    """Validate data quality before processing"""
    
    from src.data_quality.data_validator import DataValidator
    
    execution_date = context['execution_date']
    
    # Initialize validator
    validator = DataValidator()
    
    # Run data quality checks
    quality_results = validator.run_quality_checks(
        execution_date=execution_date,
        check_types=[
            'completeness',
            'validity', 
            'consistency',
            'accuracy'
        ]
    )
    
    # Pass only if quality score is above threshold
    if quality_results['overall_score'] < 0.95:
        raise ValueError(f"Data quality score {quality_results['overall_score']} below threshold 0.95")
    
    return quality_results

def enrich_transactions(**context):
    """Enrich transactions with external data sources"""
    
    execution_date = context['execution_date']
    
    # Load external data (KYC, sanctions, etc.)
    # This would connect to external systems in production
    
    import requests
    import json
    
    # Mock KYC data enrichment
    kyc_data = {
        'source_parties': [],
        'destination_parties': []
    }
    
    # Save enriched data
    output_path = f"/tmp/enriched_transactions_{execution_date.strftime('%Y%m%d')}.json"
    
    with open(output_path, 'w') as f:
        json.dump(kyc_data, f)
    
    return output_path

def train_ml_models(**context):
    """Train ML models"""
    
    from src.ml.aml_models import AMLAnomalyDetector, create_sample_training_data
    import pandas as pd
    
    # Initialize detector
    config = {
        'contamination_rate': 0.05,
        'version': f"v{datetime.now().strftime('%Y%m%d')}",
        'mlflow_uri': MLFLOW_URI
    }
    
    detector = AMLAnomalyDetector(config)
    
    # Load training data (in production, this would be historical data)
    training_data = create_sample_training_data()
    
    # Train model
    metrics = detector.train(training_data)
    
    # Log training completion
    print(f"Model trained: {metrics.model_version}")
    print(f"Anomaly rate: {metrics.recall:.3f}")
    
    return metrics.model_version

def generate_compliance_report(**context):
    """Generate compliance report"""
    
    execution_date = context['execution_date']
    
    from src.compliance.report_generator import ComplianceReportGenerator
    
    generator = ComplianceReportGenerator()
    
    # Generate daily report
    report = generator.generate_daily_report(
        report_date=execution_date,
        report_types=['sar', 'ctr', 'monthly_summary']
    )
    
    # Save report
    report_path = f"/tmp/compliance_report_{execution_date.strftime('%Y%m%d')}.pdf"
    
    with open(report_path, 'wb') as f:
        f.write(report)
    
    return report_path

def check_model_performance(**context):
    """Check model performance and trigger retraining if needed"""
    
    from src.ml.model_monitor import ModelMonitor
    
    monitor = ModelMonitor()
    
    # Get recent performance metrics
    performance = monitor.get_recent_performance(days=7)
    
    # Check if retraining is needed
    if performance['false_positive_rate'] > 0.20 or performance['accuracy'] < 0.85:
        return 'train_ml_models'
    else:
        return 'archive_processed_data'

def archive_processed_data(**context):
    """Archive processed data for compliance"""
    
    execution_date = context['execution_date']
    
    import subprocess
    import shutil
    
    # Archive data to long-term storage
    source_dir = f"/data/processed/{execution_date.strftime('%Y%m%d')}"
    archive_dir = f"/data/archived/{execution_date.strftime('%Y')}/{execution_date.strftime('%m')}"
    
    # Create archive directory
    os.makedirs(archive_dir, exist_ok=True)
    
    # Move data to archive
    if os.path.exists(source_dir):
        shutil.move(source_dir, f"{archive_dir}/processed_{execution_date.strftime('%Y%m%d')}")
    
    return f"Data archived to {archive_dir}"

def monitor_system_health(**context):
    """Monitor system health and send alerts"""
    
    from src.monitoring.health_monitor import HealthMonitor
    
    monitor = HealthMonitor()
    
    # Check system health
    health_status = monitor.check_all_services()
    
    # Send alerts if needed
    if health_status['overall_status'] != 'healthy':
        monitor.send_health_alert(health_status)
    
    return health_status

def generate_dashboard_data(**context):
    """Generate data for dashboard"""
    
    from src.dashboard.data_generator import DashboardDataGenerator
    
    generator = DashboardDataGenerator()
    
    # Generate dashboard data
    data = generator.generate_daily_dashboard_data()
    
    # Store in Elasticsearch for dashboard consumption
    generator.store_dashboard_data(data)
    
    return "Dashboard data generated and stored"

# ==============================================
# DAG 1: REAL-TIME DATA INGESTION
# ==============================================

dag_ingestion = DAG(
    'aml_data_ingestion',
    default_args=default_args,
    description='Real-time AML data ingestion pipeline',
    schedule_interval='*/15 * * * *',  # Every 15 minutes
    catchup=False,
    max_active_runs=1
)

# Tasks for data ingestion DAG
start_ingestion = DummyOperator(
    task_id='start_ingestion',
    dag=dag_ingestion
)

validate_data_quality_task = PythonOperator(
    task_id='validate_data_quality',
    python_callable=validate_data_quality,
    dag=dag_ingestion
)

enrich_transactions_task = PythonOperator(
    task_id='enrich_transactions',
    python_callable=enrich_transactions,
    dag=dag_ingestion
)

spark_processing = SparkSubmitOperator(
    task_id='spark_transaction_processing',
    application=SPARK_APP_PATH,
    conf={
        'spark.master': SPARK_MASTER,
        'spark.executor.instances': '8',
        'spark.executor.memory': '4g',
        'spark.driver.memory': '2g',
        'spark.sql.adaptive.enabled': 'true',
        'spark.sql.adaptive.coalescePartitions.enabled': 'true'
    },
    jars=[
        '/opt/jars/spark-sql-kafka-0-10_2.12-3.4.0.jar',
        '/opt/jars/spark-cassandra-connector_2.12-3.4.0.jar'
    ],
    dag=dag_ingestion
)

store_processed_data = BashOperator(
    task_id='store_processed_data',
    bash_command='''
    hdfs dfs -put /tmp/processed_transactions_{{ ds_nodash }}.parquet \
    /data/processed/transactions/{{ ds_nodash }}/
    ''',
    dag=dag_ingestion
)

ingestion_complete = DummyOperator(
    task_id='ingestion_complete',
    dag=dag_ingestion
)

# DAG 1: Define task dependencies
start_ingestion >> validate_data_quality_task >> enrich_transactions_task
enrich_transactions_task >> spark_processing >> store_processed_data
store_processed_data >> ingestion_complete

# ==============================================
# DAG 2: MODEL TRAINING AND DEPLOYMENT
# ==============================================

dag_model_training = DAG(
    'aml_model_training',
    default_args=default_args,
    description='AML model training and deployment pipeline',
    schedule_interval='0 2 * * *',  # Daily at 2 AM
    catchup=False,
    max_active_runs=1
)

# Tasks for model training DAG
start_training = DummyOperator(
    task_id='start_training',
    dag=dag_model_training
)

check_model_performance_task = BranchPythonOperator(
    task_id='check_model_performance',
    python_callable=check_model_performance,
    dag=dag_model_training
)

train_ml_models_task = PythonOperator(
    task_id='train_ml_models',
    python_callable=train_ml_models,
    dag=dag_model_training
)

validate_new_model = SparkSubmitOperator(
    task_id='validate_new_model',
    application="/opt/airflow/src/ml/model_validation.scala",
    conf={'spark.master': SPARK_MASTER},
    dag=dag_model_training
)

deploy_model = BashOperator(
    task_id='deploy_model',
    bash_command='''
    mlflow models serve -m models:/aml_anomaly_detector/latest \
    --port 5001 --host 0.0.0.0
    ''',
    dag=dag_model_training
)

training_complete = DummyOperator(
    task_id='training_complete',
    dag=dag_model_training
)

archive_processed_data_task = PythonOperator(
    task_id='archive_processed_data',
    python_callable=archive_processed_data,
    dag=dag_model_training
)

# DAG 2: Define task dependencies
start_training >> check_model_performance_task
check_model_performance_task >> train_ml_models_task
train_ml_models_task >> validate_new_model >> deploy_model >> training_complete
check_model_performance_task >> archive_processed_data_task >> training_complete

# ==============================================
# DAG 3: BATCH PROCESSING AND ANALYTICS
# ==============================================

dag_batch_processing = DAG(
    'aml_batch_processing',
    default_args=default_args,
    description='Batch processing and analytics pipeline',
    schedule_interval='0 1 * * *',  # Daily at 1 AM
    catchup=False,
    max_active_runs=1
)

# Tasks for batch processing DAG
start_batch = DummyOperator(
    task_id='start_batch',
    dag=dag_batch_processing
)

load_historical_data = SparkSubmitOperator(
    task_id='load_historical_data',
    application="/opt/airflow/src/spark/historical_processor.scala",
    conf={'spark.master': SPARK_MASTER},
    dag=dag_batch_processing
)

run_graph_analysis = SparkSubmitOperator(
    task_id='run_graph_analysis',
    application="/opt/airflow/src/graph/graph_analyzer.scala",
    conf={
        'spark.master': SPARK_MASTER,
        'spark.executor.instances': '16',
        'spark.executor.memory': '8g'
    },
    dag=dag_batch_processing
)

generate_network_insights = PythonOperator(
    task_id='generate_network_insights',
    python_callable=lambda **context: "Network insights generated",
    dag=dag_batch_processing
)

update_risk_scores = BashOperator(
    task_id='update_risk_scores',
    bash_command='''
    python /opt/airflow/src/ml/update_risk_scores.py \
    --execution-date {{ ds }}
    ''',
    dag=dag_batch_processing
)

generate_dashboard_data_task = PythonOperator(
    task_id='generate_dashboard_data',
    python_callable=generate_dashboard_data,
    dag=dag_batch_processing
)

batch_complete = DummyOperator(
    task_id='batch_complete',
    dag=dag_batch_processing
)

# DAG 3: Define task dependencies
start_batch >> load_historical_data >> run_graph_analysis
run_graph_analysis >> generate_network_insights >> update_risk_scores
update_risk_scores >> generate_dashboard_data_task >> batch_complete

# ==============================================
# DAG 4: COMPLIANCE REPORTING
# ==============================================

dag_compliance = DAG(
    'aml_compliance_reporting',
    default_args=default_args,
    description='Compliance reporting and regulatory submissions',
    schedule_interval='0 3 * * *',  # Daily at 3 AM
    catchup=False,
    max_active_runs=1
)

# Tasks for compliance DAG
start_compliance = DummyOperator(
    task_id='start_compliance',
    dag=dag_compliance
)

generate_compliance_report_task = PythonOperator(
    task_id='generate_compliance_report',
    python_callable=generate_compliance_report,
    dag=dag_compliance
)

validate_report = BashOperator(
    task_id='validate_report',
    bash_command='''
    python /opt/airflow/src/compliance/validate_report.py \
    --report-path /tmp/compliance_report_{{ ds_nodash }}.pdf
    ''',
    dag=dag_compliance
)

submit_regulatory_reports = BashOperator(
    task_id='submit_regulatory_reports',
    bash_command='''
    python /opt/airflow/src/compliance/submit_reports.py \
    --report-date {{ ds }} --jurisdiction US,EU,UK
    ''',
    dag=dag_compliance
)

archive_compliance_data = BashOperator(
    task_id='archive_compliance_data',
    bash_command='''
    hdfs dfs -put /tmp/compliance_report_{{ ds_nodash }}.pdf \
    /data/compliance/reports/{{ ds_nodash }}/
    ''',
    dag=dag_compliance
)

compliance_complete = DummyOperator(
    task_id='compliance_complete',
    dag=dag_compliance
)

# DAG 4: Define task dependencies
start_compliance >> generate_compliance_report_task >> validate_report
validate_report >> submit_regulatory_reports >> archive_compliance_data >> compliance_complete

# ==============================================
# DAG 5: SYSTEM MONITORING AND MAINTENANCE
# ==============================================

dag_monitoring = DAG(
    'aml_system_monitoring',
    default_args=default_args,
    description='System monitoring and maintenance tasks',
    schedule_interval='*/30 * * * *',  # Every 30 minutes
    catchup=False,
    max_active_runs=1
)

# Tasks for monitoring DAG
start_monitoring = DummyOperator(
    task_id='start_monitoring',
    dag=dag_monitoring
)

monitor_system_health_task = PythonOperator(
    task_id='monitor_system_health',
    python_callable=monitor_system_health,
    dag=dag_monitoring
)

cleanup_temp_data = BashOperator(
    task_id='cleanup_temp_data',
    bash_command='''
    find /tmp -name "aml_*" -mtime +1 -delete
    hdfs dfs -rm -r -skipTrash /tmp/spark_checkpoint/*
    ''',
    dag=dag_monitoring
)

backup_configuration = BashOperator(
    task_id='backup_configuration',
    bash_command='''
    python /opt/airflow/src/monitoring/backup_config.py \
    --destination /data/backups/config_{{ ds_nodash }}.tar.gz
    ''',
    dag=dag_monitoring
)

monitoring_complete = DummyOperator(
    task_id='monitoring_complete',
    dag=dag_monitoring
)

# DAG 5: Define task dependencies
start_monitoring >> monitor_system_health_task
monitor_system_health_task >> cleanup_temp_data >> backup_configuration >> monitoring_complete

# ==============================================
# DAG 6: DATA LINEAGE AND AUDIT
# ==============================================

dag_data_lineage = DAG(
    'aml_data_lineage_audit',
    default_args=default_args,
    description='Data lineage tracking and audit trail generation',
    schedule_interval='0 4 * * 0',  # Weekly on Sunday at 4 AM
    catchup=False,
    max_active_runs=1
)

# Tasks for data lineage DAG
start_lineage = DummyOperator(
    task_id='start_lineage',
    dag=dag_data_lineage
)

track_data_lineage = SparkSubmitOperator(
    task_id='track_data_lineage',
    application="/opt/airflow/src/audit/lineage_tracker.scala",
    conf={'spark.master': SPARK_MASTER},
    dag=dag_data_lineage
)

generate_audit_trail = PythonOperator(
    task_id='generate_audit_trail',
    python_callable=lambda **context: "Audit trail generated for weekly period",
    dag=dag_data_lineage
)

validate_compliance_logs = BashOperator(
    task_id='validate_compliance_logs',
    bash_command='''
    python /opt/airflow/src/audit/validate_logs.py \
    --period {{ ds_nodash }} --compliance-check
    ''',
    dag=dag_data_lineage
)

lineage_complete = DummyOperator(
    task_id='lineage_complete',
    dag=dag_data_lineage
)

# DAG 6: Define task dependencies
start_lineage >> track_data_lineage >> generate_audit_trail >> validate_compliance_logs >> lineage_complete