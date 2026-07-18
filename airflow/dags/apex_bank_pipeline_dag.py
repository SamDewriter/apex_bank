from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="apex_bank_transaction_platform",
    description="Bronze -> Silver -> Integration -> Gold pipeline for Apex Bank's transaction data platform",
    schedule_interval="0 1 * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    default_args=default_args,
    max_active_runs=1,
) as dag:

    bronze_task_names = [
        "ingest_transactions", "ingest_customers", "ingest_accounts", "ingest_branch",
        "ingest_mobile_banking", "ingest_internet_banking", "ingest_atm", "ingest_pos",
        "ingest_card", "ingest_exchange_rate",
    ]
    bronze_tasks = [
        BashOperator(task_id=f"bronze_{name}", bash_command=f"python -m bronze.{name}")
        for name in bronze_task_names
    ]

    silver_standardize = BashOperator(
        task_id="silver_standardize_transactions", bash_command="python -m silver.standardize_transactions"
    )
    silver_validate = BashOperator(
        task_id="silver_validate_transactions", bash_command="python -m silver.validate_transactions"
    )
    silver_dedupe = BashOperator(
        task_id="silver_dedupe_transactions", bash_command="python -m silver.dedupe_transactions"
    )
    silver_merge = BashOperator(
        task_id="silver_merge_transactions", bash_command="python -m silver.merge_transactions"
    )
    silver_customers = BashOperator(task_id="silver_customers", bash_command="python -m silver.silver_customers")
    silver_accounts = BashOperator(task_id="silver_accounts", bash_command="python -m silver.silver_accounts")
    silver_branch = BashOperator(task_id="silver_branch", bash_command="python -m silver.silver_branch")

    build_unified = BashOperator(
        task_id="build_unified_transactions", bash_command="python -m integration.build_unified_transactions"
    )

    gold_task_names = [
        "dim_customer", "dim_account", "dim_branch", "dim_date", "fact_transactions",
        "daily_transaction_summary", "customer_360", "fraud_monitoring_dataset",
        "regulatory_reporting_dataset",
    ]
    gold_tasks = {
        name: BashOperator(task_id=f"gold_{name}", bash_command=f"python -m gold.{name}")
        for name in gold_task_names
    }

    data_quality_checks = BashOperator(
        task_id="data_quality_checks", bash_command="python -m dq.data_quality_checks"
    )

    bronze_tasks >> silver_standardize >> silver_validate >> silver_dedupe >> silver_merge
    bronze_tasks >> [silver_customers, silver_accounts, silver_branch]
    [silver_merge, silver_customers, silver_accounts, silver_branch] >> build_unified

    dimension_tasks = [gold_tasks["dim_customer"], gold_tasks["dim_account"], gold_tasks["dim_branch"], gold_tasks["dim_date"]]
    build_unified >> dimension_tasks >> gold_tasks["fact_transactions"]

    downstream_gold_tasks = [
        gold_tasks["daily_transaction_summary"],
        gold_tasks["customer_360"],
        gold_tasks["fraud_monitoring_dataset"],
        gold_tasks["regulatory_reporting_dataset"],
    ]
    gold_tasks["fact_transactions"] >> downstream_gold_tasks
    gold_tasks["fact_transactions"] >> data_quality_checks
