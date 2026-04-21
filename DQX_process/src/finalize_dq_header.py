# Databricks notebook source
# MAGIC %md
# MAGIC # Finalize DQ Run Header
# MAGIC
# MAGIC **Purpose**: Aggregate results from all foreach iterations and update the DQ run header
# MAGIC with final statistics.
# MAGIC
# MAGIC **Pipeline Position**: Runs after the foreach_dq_checks task completes (all iterations).
# MAGIC
# MAGIC **Operations**:
# MAGIC 1. Query dq_table_run_log to aggregate statistics for this run
# MAGIC 2. Determine overall status (ERROR > FAIL > PASS)
# MAGIC 3. Update dq_run_header with final stats using MERGE
# MAGIC 4. Generate execution summary JSON

# COMMAND ----------

import json
import logging
import time
from datetime import datetime
from typing import Tuple, Dict, Any

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Production Configuration Constants
class DQConfig:
    """Centralized configuration for DQ batch processing."""
    DQ_RUN_HEADER_TABLE = "keap_shr_enr_dev.audit_control.dbx_dq_run_header"
    DQ_TABLE_RUN_LOG_TABLE = "keap_shr_enr_dev.audit_control.dbx_dq_table_run_log"
    DQ_AGGREGATE_RESULTS_TABLE = "keap_shr_enr_dev.audit_control.dbx_dq_aggregate_results"
    DQ_QUARANTINE_TABLE = "keap_shr_enr_dev.audit_control.dbx_dq_quarantine_log"
    MAX_RETRIES = 3
    RETRY_DELAY_SECONDS = 5

logger.info("Finalize DQ Run Header notebook started")

# COMMAND ----------

# Create widgets to receive parameters from upstream tasks
dbutils.widgets.text("job_id", "", "Job ID")
dbutils.widgets.text("job_run_id", "", "Job Run ID")
dbutils.widgets.text("pipeline_configurations", "", "Pipeline Configurations")

# COMMAND ----------

# Retrieve and validate widget parameters
job_id = dbutils.widgets.get("job_id")
job_run_id = dbutils.widgets.get("job_run_id")
run_id = job_run_id

required_fields = {'job_id': job_id, 'job_run_id': job_run_id}
missing_fields = [field for field, value in required_fields.items() if not value]
if missing_fields:
    raise ValueError(f"Missing required widget parameters: {', '.join(missing_fields)}")

logger.info(f"Job ID: {job_id}, Run ID: {run_id}")

# COMMAND ----------

def execute_with_retry(func, max_retries: int = DQConfig.MAX_RETRIES,
                       delay: int = DQConfig.RETRY_DELAY_SECONDS, *args, **kwargs):
    """Execute a function with retry logic."""
    last_exception = None
    for attempt in range(max_retries):
        try:
            return func(*args, **kwargs)
        except Exception as e:
            last_exception = e
            if attempt < max_retries - 1:
                logger.warning(f"Attempt {attempt + 1}/{max_retries} failed: {str(e)}. Retrying in {delay}s...")
                time.sleep(delay)
            else:
                logger.error(f"All {max_retries} attempts failed")
    raise last_exception


def aggregate_run_statistics(run_id: str, table_run_log: str = None) -> Dict[str, Any]:
    """Aggregate statistics from dq_table_run_log for a given run_id."""
    if table_run_log is None:
        table_run_log = DQConfig.DQ_TABLE_RUN_LOG_TABLE

    query = f"""
    SELECT
        COUNT(*) as total_tables,
        SUM(CASE WHEN row_error_count = 0 AND check_exception_count = 0 THEN 1 ELSE 0 END) as tables_success,
        SUM(CASE WHEN row_error_count > 0 THEN 1 ELSE 0 END) as tables_failed,
        SUM(CASE WHEN check_exception_count > 0 THEN 1 ELSE 0 END) as tables_error,
        MIN(check_start_ts) as run_start_time,
        MAX(check_end_ts) as run_end_time,
        SUM(row_count) as total_rows,
        SUM(row_error_count) as total_errors,
        SUM(row_warn_count) as total_warnings
    FROM {table_run_log}
    WHERE run_id = '{run_id}'
    """
    result = spark.sql(query).first()

    if result is None or result.total_tables == 0:
        logger.warning(f"No records found in table_run_log for run_id: {run_id}")
        return {
            'total_tables': 0, 'tables_success': 0,
            'tables_failed': 0, 'tables_error': 0,
            'run_start_time': None, 'run_end_time': None,
            'total_rows': 0, 'total_errors': 0, 'total_warnings': 0
        }

    return {
        'total_tables': result.total_tables,
        'tables_success': result.tables_success or 0,
        'tables_failed': result.tables_failed or 0,
        'tables_error': result.tables_error or 0,
        'run_start_time': result.run_start_time,
        'run_end_time': result.run_end_time,
        'total_rows': result.total_rows or 0,
        'total_errors': result.total_errors or 0,
        'total_warnings': result.total_warnings or 0
    }

# COMMAND ----------

def finalize_dq_run_header(job_id: str, run_id: str,
                           stats: Dict[str, Any], target_table: str = None) -> Tuple[bool, str]:
    """
    Finalize DQ run header with final statistics using MERGE.
    """
    if target_table is None:
        target_table = DQConfig.DQ_RUN_HEADER_TABLE

    try:
        if not run_id or not job_id:
            raise ValueError("run_id and job_id are required")

        run_end_time = datetime.now()

        # Determine overall status
        if stats['tables_error'] > 0:
            overall_status = "ERROR"
        elif stats['tables_failed'] > 0:
            overall_status = "FAIL"
        else:
            overall_status = "PASS"

        # Build message
        message = (f"Processed {stats['total_tables']} tables: "
                   f"{stats['tables_success']} passed, "
                   f"{stats['tables_failed']} failed, "
                   f"{stats['tables_error']} errors")

        # MERGE to update existing record
        merge_sql = f"""
        MERGE INTO {target_table} AS target
        USING (SELECT '{run_id}' AS run_id) AS source
        ON target.run_id = source.run_id
        WHEN MATCHED THEN UPDATE SET
            run_end_time = CAST('{run_end_time}' AS TIMESTAMP),
            status = '{overall_status}',
            total_tables = {stats['total_tables']},
            tables_success = {stats['tables_success']},
            tables_failed = {stats['tables_failed']},
            tables_error = {stats['tables_error']},
            message = '{message}',
            load_dttm = current_timestamp()
        """
        spark.sql(merge_sql)

        logger.info(f"DQ Run Header finalized: {overall_status}")
        return True, f"Run header updated: {overall_status}"

    except Exception as e:
        error_msg = f"Failed to finalize DQ run header: {str(e)}"
        logger.error(error_msg)
        return False, error_msg

# COMMAND ----------

# Main Execution: Aggregate statistics and finalize DQ run header
logger.info("Starting DQ run finalization")

# Step 1: Aggregate statistics
dq_run_stats = aggregate_run_statistics(run_id, DQConfig.DQ_TABLE_RUN_LOG_TABLE)

print(f"Total tables processed: {dq_run_stats['total_tables']}")
print(f"Tables success: {dq_run_stats['tables_success']}")
print(f"Tables failed: {dq_run_stats['tables_failed']}")
print(f"Tables error: {dq_run_stats['tables_error']}")

# Step 2: Finalize run header
success, msg = execute_with_retry(
    finalize_dq_run_header,
    DQConfig.MAX_RETRIES,
    DQConfig.RETRY_DELAY_SECONDS,
    job_id, run_id, dq_run_stats
)

if not success:
    logger.error(f"Failed to finalize: {msg}")
    raise RuntimeError(msg)

# Determine final status
if dq_run_stats['tables_error'] > 0:
    final_status = "ERROR"
elif dq_run_stats['tables_failed'] > 0:
    final_status = "FAIL"
else:
    final_status = "PASS"

print(f"DQ RUN FINALIZED: {final_status}")
print(f"  Run ID: {run_id}")
print(f"  Total: {dq_run_stats['total_tables']} | Pass: {dq_run_stats['tables_success']} | Fail: {dq_run_stats['tables_failed']} | Error: {dq_run_stats['tables_error']}")
