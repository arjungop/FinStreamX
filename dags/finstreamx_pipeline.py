"""
FinStreamX Data Pipeline DAG

Orchestrates the complete data pipeline:
1. Bronze to Silver transformation
2. Silver to Gold aggregation  
3. Data warehouse loading
4. Data quality checks
5. Alerting on failures

Scheduled to run daily at 2 AM UTC.
"""

from datetime import datetime, timedelta
from pathlib import Path
import sys

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule

# Add src to path for imports
sys.path.insert(0, str(Path(__file__).parent.parent))

from src.transformers.bronze_to_silver import BronzeToSilverTransformer
from src.transformers.silver_to_gold import SilverToGoldTransformer
from src.warehouse.warehouse_manager import WarehouseManager


# =============================================================================
# Default Arguments
# =============================================================================

default_args = {
    "owner": "finstreamx",
    "depends_on_past": False,
    "email": ["data-alerts@finstreamx.com"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(hours=2),
}


# =============================================================================
# Task Functions
# =============================================================================

def check_bronze_data(**context) -> str:
    """
    Check if there's new data in the bronze layer to process.
    
    Returns:
        Branch task id based on data availability
    """
    from src.config import get_settings
    
    settings = get_settings()
    bronze_path = settings.data_lake.raw_path / "transactions"
    
    # Check for today's partition
    execution_date = context["execution_date"]
    partition_date = execution_date.strftime("%Y-%m-%d")
    partition_path = bronze_path / f"partition_date={partition_date}"
    
    if partition_path.exists() and any(partition_path.glob("*.parquet")):
        context["ti"].xcom_push(key="partition_date", value=partition_date)
        return "bronze_to_silver"
    else:
        return "no_data_to_process"


def run_bronze_to_silver(**context) -> dict:
    """
    Execute bronze to silver transformation.
    
    Returns:
        Transformation statistics
    """
    partition_date = context["ti"].xcom_pull(
        task_ids="check_bronze_data",
        key="partition_date"
    )
    
    transformer = BronzeToSilverTransformer()
    output_file = transformer.transform(partition_date=partition_date)
    
    stats = transformer.get_stats()
    
    # Push stats to XCom for downstream tasks
    context["ti"].xcom_push(key="bronze_to_silver_stats", value=stats)
    context["ti"].xcom_push(key="silver_output_file", value=str(output_file))
    
    return stats


def run_silver_to_gold(**context) -> dict:
    """
    Execute silver to gold transformation.
    
    Returns:
        Transformation statistics
    """
    partition_date = context["ti"].xcom_pull(
        task_ids="check_bronze_data",
        key="partition_date"
    )
    
    transformer = SilverToGoldTransformer()
    outputs = transformer.transform(partition_date=partition_date)
    
    stats = transformer.get_stats()
    
    # Push stats to XCom
    context["ti"].xcom_push(key="silver_to_gold_stats", value=stats)
    context["ti"].xcom_push(
        key="gold_output_files",
        value={k: str(v) for k, v in outputs.items()}
    )
    
    return stats


def load_to_warehouse(**context) -> dict:
    """
    Load gold layer data to DuckDB warehouse.
    
    Returns:
        Load statistics
    """
    partition_date = context["ti"].xcom_pull(
        task_ids="check_bronze_data",
        key="partition_date"
    )
    
    with WarehouseManager() as wh:
        # Ensure schema exists
        wh.initialize_schema()
        wh.populate_time_dimension()
        wh.load_payment_methods()
        
        # Load facts
        facts_loaded = wh.load_facts_from_gold(partition_date=partition_date)
        
        # Get KPIs for validation
        kpis = wh.get_kpi_summary()
    
    stats = {
        "facts_loaded": facts_loaded,
        "kpis": kpis,
    }
    
    context["ti"].xcom_push(key="warehouse_load_stats", value=stats)
    
    return stats


def run_data_quality_checks(**context) -> dict:
    """
    Run data quality checks on the pipeline outputs.
    
    Returns:
        Quality check results
    """
    bronze_stats = context["ti"].xcom_pull(
        task_ids="bronze_to_silver",
        key="bronze_to_silver_stats"
    )
    gold_stats = context["ti"].xcom_pull(
        task_ids="silver_to_gold",
        key="silver_to_gold_stats"
    )
    
    quality_results = {
        "checks_passed": 0,
        "checks_failed": 0,
        "issues": [],
    }
    
    # Check 1: Records processed
    if bronze_stats and bronze_stats.get("records_read", 0) > 0:
        quality_results["checks_passed"] += 1
    else:
        quality_results["checks_failed"] += 1
        quality_results["issues"].append("No records processed in bronze to silver")
    
    # Check 2: Duplicate removal rate
    if bronze_stats:
        dup_rate = bronze_stats.get("duplicates_removed", 0) / max(bronze_stats.get("records_read", 1), 1)
        if dup_rate < 0.5:  # Less than 50% duplicates
            quality_results["checks_passed"] += 1
        else:
            quality_results["checks_failed"] += 1
            quality_results["issues"].append(f"High duplicate rate: {dup_rate:.2%}")
    
    # Check 3: Gold aggregations created
    if gold_stats and gold_stats.get("aggregations_created", 0) >= 5:
        quality_results["checks_passed"] += 1
    else:
        quality_results["checks_failed"] += 1
        quality_results["issues"].append("Not all gold aggregations created")
    
    context["ti"].xcom_push(key="quality_results", value=quality_results)
    
    # Raise exception if critical checks failed
    if quality_results["checks_failed"] > 1:
        raise ValueError(f"Data quality checks failed: {quality_results['issues']}")
    
    return quality_results


def send_success_notification(**context) -> None:
    """
    Send success notification with pipeline summary.
    """
    bronze_stats = context["ti"].xcom_pull(
        task_ids="bronze_to_silver",
        key="bronze_to_silver_stats"
    )
    gold_stats = context["ti"].xcom_pull(
        task_ids="silver_to_gold",
        key="silver_to_gold_stats"
    )
    warehouse_stats = context["ti"].xcom_pull(
        task_ids="load_to_warehouse",
        key="warehouse_load_stats"
    )
    
    # In production, this would send to Slack/email
    summary = f"""
    FinStreamX Pipeline Complete ✅
    
    Bronze → Silver:
    - Files processed: {bronze_stats.get('files_processed', 0) if bronze_stats else 'N/A'}
    - Records: {bronze_stats.get('records_written', 0) if bronze_stats else 'N/A'}
    - Duplicates removed: {bronze_stats.get('duplicates_removed', 0) if bronze_stats else 'N/A'}
    
    Silver → Gold:
    - Aggregations created: {gold_stats.get('aggregations_created', 0) if gold_stats else 'N/A'}
    
    Warehouse:
    - Facts loaded: {warehouse_stats.get('facts_loaded', 0) if warehouse_stats else 'N/A'}
    """
    
    print(summary)


def send_failure_notification(**context) -> None:
    """
    Send failure notification with error details.
    """
    # Get exception info
    ti = context["ti"]
    
    # In production, this would send to PagerDuty/Slack
    print(f"FinStreamX Pipeline FAILED ❌ - Check logs for details")



# =============================================================================
# DAG Definition
# =============================================================================

with DAG(
    dag_id="finstreamx_daily_pipeline",
    default_args=default_args,
    description="FinStreamX daily data pipeline: bronze → silver → gold → warehouse",
    schedule_interval="0 2 * * *",  # Daily at 2 AM UTC
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["finstreamx", "data-pipeline", "production"],
    doc_md=__doc__,
) as dag:
    
    # Start
    start = EmptyOperator(task_id="start")
    
    # Check for new data
    check_data = BranchPythonOperator(
        task_id="check_bronze_data",
        python_callable=check_bronze_data,
    )
    
    # No data branch
    no_data = EmptyOperator(task_id="no_data_to_process")
    
    # Bronze to Silver
    bronze_to_silver = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=run_bronze_to_silver,
    )
    
    # Silver to Gold
    silver_to_gold = PythonOperator(
        task_id="silver_to_gold",
        python_callable=run_silver_to_gold,
    )
    
    # Load to Warehouse
    load_warehouse = PythonOperator(
        task_id="load_to_warehouse",
        python_callable=load_to_warehouse,
    )
    
    # Data Quality Checks
    quality_checks = PythonOperator(
        task_id="data_quality_checks",
        python_callable=run_data_quality_checks,
    )
    
    # Success notification
    success_notify = PythonOperator(
        task_id="success_notification",
        python_callable=send_success_notification,
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )
    
    # Failure notification
    failure_notify = PythonOperator(
        task_id="failure_notification",
        python_callable=send_failure_notification,
        trigger_rule=TriggerRule.ONE_FAILED,
    )
    
    # End
    end = EmptyOperator(
        task_id="end",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )
    
    # Define dependencies
    start >> check_data
    
    # Branch: data exists
    check_data >> bronze_to_silver >> silver_to_gold >> load_warehouse >> quality_checks
    
    # Branch: no data
    check_data >> no_data >> end
    
    # Quality checks lead to notifications
    quality_checks >> [success_notify, failure_notify]
    
    # Both notifications lead to end
    [success_notify, failure_notify] >> end


# =============================================================================
# Standalone Data Generation DAG
# =============================================================================

with DAG(
    dag_id="finstreamx_generate_sample_data",
    default_args=default_args,
    description="Generate sample transaction data for testing",
    schedule_interval=None,  # Manual trigger only
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["finstreamx", "development", "testing"],
) as sample_dag:
    
    def generate_sample_transactions(**context) -> dict:
        """Generate sample transaction data and save to bronze layer."""
        from src.producers.transaction_producer import TransactionProducer
        from src.consumers.transaction_consumer import TransactionConsumer
        import json
        from pathlib import Path
        from datetime import datetime
        from src.config import get_settings
        
        settings = get_settings()
        
        # Generate sample transactions
        producer = TransactionProducer(num_users=100, fraud_rate=0.05)
        transactions = producer.generate_batch(size=1000)
        
        # Save directly to bronze layer (simulating consumer output)
        partition_date = datetime.utcnow().strftime("%Y-%m-%d")
        output_dir = settings.data_lake.raw_path / "transactions" / f"partition_date={partition_date}"
        output_dir.mkdir(parents=True, exist_ok=True)
        
        # Use consumer to process and save
        consumer = TransactionConsumer()
        for tx in transactions:
            consumer.process_message(tx.to_dict())
        
        # Force flush
        consumer._flush_buffer()
        
        return {
            "transactions_generated": len(transactions),
            "partition_date": partition_date,
        }
    
    generate = PythonOperator(
        task_id="generate_sample_transactions",
        python_callable=generate_sample_transactions,
    )


# =============================================================================  
# Hourly Streaming Monitor DAG
# =============================================================================

with DAG(
    dag_id="finstreamx_streaming_monitor",
    default_args=default_args,
    description="Monitor streaming consumer health and metrics",
    schedule_interval="*/15 * * * *",  # Every 15 minutes
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["finstreamx", "monitoring", "streaming"],
) as monitor_dag:
    
    def check_consumer_health(**context) -> dict:
        """Check health of streaming consumer."""
        from src.config import get_settings
        from pathlib import Path
        from datetime import datetime, timedelta
        
        settings = get_settings()
        bronze_path = settings.data_lake.raw_path / "transactions"
        
        # Check for recent files
        recent_threshold = datetime.utcnow() - timedelta(hours=1)
        recent_files = 0
        
        if bronze_path.exists():
            for partition_dir in bronze_path.iterdir():
                if partition_dir.is_dir():
                    for f in partition_dir.glob("*.parquet"):
                        if datetime.fromtimestamp(f.stat().st_mtime) > recent_threshold:
                            recent_files += 1
        
        health_status = {
            "recent_files": recent_files,
            "is_healthy": recent_files > 0,
            "checked_at": datetime.utcnow().isoformat(),
        }
        
        if not health_status["is_healthy"]:
            print("⚠️ No recent data files detected - consumer may be down")
        
        return health_status
    
    def check_dlq_size(**context) -> dict:
        """Check dead letter queue for failed messages."""
        from src.config import get_settings
        
        settings = get_settings()
        dlq_path = settings.data_lake.raw_path / "dead_letter_queue"
        
        dlq_files = list(dlq_path.glob("*.json")) if dlq_path.exists() else []
        
        dlq_status = {
            "dlq_count": len(dlq_files),
            "alert": len(dlq_files) > 100,
        }
        
        if dlq_status["alert"]:
            print(f"⚠️ High DLQ count: {len(dlq_files)} failed messages")
        
        return dlq_status
    
    consumer_health = PythonOperator(
        task_id="check_consumer_health",
        python_callable=check_consumer_health,
    )
    
    dlq_check = PythonOperator(
        task_id="check_dlq_size",
        python_callable=check_dlq_size,
    )
    
    [consumer_health, dlq_check]
