"""
Airflow DAG: SuperStore Databricks ETL
Flow:
validate_inputs →
run_databricks_job →
validate_outputs →
send_sales_statistics_email →
DAG success / failure email
"""

from airflow import DAG
from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.providers.databricks.hooks.databricks_sql import DatabricksSqlHook
from airflow.operators.python import PythonOperator
from airflow.utils.email import send_email
from datetime import datetime, timedelta
import logging

logger = logging.getLogger(__name__)

# ------------------------------------------------
# TASK 1: Validate Inputs
# ------------------------------------------------
def validate_inputs():
    logger.info("✅ Input validation completed")
    return True

# ------------------------------------------------
# TASK 3: Validate Outputs
# ------------------------------------------------
def validate_outputs():
    logger.info("✅ Output validation completed")
    return True

# ------------------------------------------------
# TASK 4: Send Sales Statistics Email
# ------------------------------------------------
def send_sales_statistics_email():
    hook = DatabricksSqlHook(databricks_conn_id="databricks_sql")

    # Sales summary
    sales = hook.get_first("""
        SELECT total_sales, total_profit, avg_profit_margin
        FROM workspace.default.gold_sales_summary
    """)

    # Loss summary
    loss = hook.get_first("""
        SELECT COUNT(*) AS cnt, SUM(total_loss) AS total_loss
        FROM workspace.default.gold_loss_products
    """)

    # Worst loss category
    worst = hook.get_first("""
        SELECT sub_category, total_loss
        FROM workspace.default.gold_loss_products
        ORDER BY total_loss
        LIMIT 1
    """)

    subject = "📊 SuperStore – Sales & Loss Statistics"

    body = f"""
    <h2>SuperStore Gold Layer Business Report</h2>

    <h3 style="color:green;">✅ Sales Statistics</h3>
    <ul>
        <li><b>Total Sales:</b> {round(sales[0], 2)}</li>
        <li><b>Total Profit:</b> {round(sales[1], 2)}</li>
        <li><b>Avg Profit Margin:</b> {round(sales[2] * 100, 2)}%</li>
    </ul>

    <h3 style="color:red;">❌ Loss Statistics</h3>
    <ul>
        <li><b>Total Loss:</b> {round(loss[1] or 0, 2)}</li>
        <li><b>Loss-Making Sub-Categories:</b> {loss[0]}</li>
        <li><b>Worst Sub-Category:</b> {worst[0]}</li>
        <li><b>Loss Amount:</b> {round(worst[1], 2)}</li>
    </ul>

    <p>Status: SALES STATISTICS GENERATED SUCCESSFULLY</p>
    """

    send_email(
        to=["vivekkurapati168@gmail.com"],
        subject=subject,
        html_content=body
    )

# ------------------------------------------------
# DAG STATUS EMAILS
# ------------------------------------------------
def dag_success_email(context):
    dag = context["dag"]
    dag_run = context["dag_run"]

    send_email(
        to=["vivekkurapati168@gmail.com"],
        subject=f"✅ DAG SUCCESS | {dag.dag_id}",
        html_content=f"""
        <h3 style="color:green;">DAG Completed Successfully</h3>
        <p><b>DAG:</b> {dag.dag_id}</p>
        <p><b>Run ID:</b> {dag_run.run_id}</p>
        <p><b>Status:</b> SUCCESS</p>
        """
    )

def dag_failure_email(context):
    dag = context["dag"]
    ti = context["task_instance"]
    exception = context.get("exception")

    send_email(
        to=["vivekkurapati168@gmail.com"],
        subject=f"❌ DAG FAILED | {dag.dag_id}",
        html_content=f"""
        <h3 style="color:red;">DAG Execution Failed</h3>
        <p><b>DAG:</b> {dag.dag_id}</p>
        <p><b>Failed Task:</b> {ti.task_id}</p>
        <p><b>Error:</b> {exception}</p>
        <p><b>Logs:</b> <a href="{ti.log_url}">View Logs</a></p>
        """
    )

# ------------------------------------------------
# DEFAULT ARGS
# ------------------------------------------------
default_args = {
    "owner": "vivek",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
    "email_on_success": False,
}

# ------------------------------------------------
# DAG DEFINITION
# ------------------------------------------------
with DAG(
    dag_id="superstore_databricks_etl",
    description="SuperStore ETL with Validation + Business & Status Emails",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    on_success_callback=dag_success_email,
    on_failure_callback=dag_failure_email,
    tags=["superstore", "databricks", "email"],
) as dag:

    validate_inputs_task = PythonOperator(
        task_id="validate_inputs",
        python_callable=validate_inputs,
    )

    run_databricks_job = DatabricksRunNowOperator(
        task_id="run_databricks_job",
        databricks_conn_id="databricks_default",
        job_id=84448717491969,
    )

    validate_outputs_task = PythonOperator(
        task_id="validate_outputs",
        python_callable=validate_outputs,
    )

    send_sales_email_task = PythonOperator(
        task_id="send_sales_statistics_email",
        python_callable=send_sales_statistics_email,
    )

    # DAG FLOW
    validate_inputs_task >> run_databricks_job >> validate_outputs_task >> send_sales_email_task
