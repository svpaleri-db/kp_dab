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

# Configure structured logging for production
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Production Configuration Constants
class DQConfig:
    """Centralized configuration for DQ batch processing."""
    
    # Table names
    DQ_RUN_HEADER_TABLE = "sithara_vp.dqx.dbx_dq_run_header"
    DQ_TABLE_RUN_LOG_TABLE = "sithara_vp.dqx.dqx_dq_table_run_log"
    DQ_AGGREGATE_RESULTS_TABLE = "sithara_vp.dqx.dq_aggregate_results"
    DQ_QUARANTINE_TABLE = "sithara_vp.dqx.dq_quarantine_log"
    
    # Retry configuration
    MAX_RETRIES = 3
    RETRY_DELAY_SECONDS = 5

logger.info("Finalize DQ Run Header notebook started")

# COMMAND ----------

# Create widgets to receive parameters from upstream tasks
try:
    dbutils.widgets.text("job_id", "", "Job ID")
    dbutils.widgets.text("job_run_id", "", "Job Run ID")
    # dbutils.widgets.text("task_run_id", "", "Task Run ID")
    dbutils.widgets.text("pipeline_configurations", "", "Pipeline Configurations")
    
    logger.info("Widgets created successfully")
    print("✓ Widgets created for upstream task parameters")
except Exception as e:
    logger.warning(f"Widget creation warning: {str(e)}")
    print(f"⚠ Widget warning: {str(e)}")

# COMMAND ----------

# Retrieve and validate widget parameters
try:
    job_id = dbutils.widgets.get("job_id")
    job_run_id = dbutils.widgets.get("job_run_id")
    # task_run_id = dbutils.widgets.get("task_run_id")
    # pipeline_config_json = dbutils.widgets.get("pipeline_configurations")
    
    # Use job_run_id as run_id (same as initialization notebook)
    run_id = job_run_id
    
    # Validate required fields
    required_fields = {
        'job_id': job_id,
        'job_run_id': job_run_id
    }
    
    missing_fields = [field for field, value in required_fields.items() if not value]
    
    if missing_fields:
        raise ValueError(f"Missing required widget parameters: {', '.join(missing_fields)}")
    
    logger.info(f"Job ID: {job_id}")
    logger.info(f"Run ID: {run_id}")
    # logger.info(f"Task Run ID: {task_run_id}")
    # logger.info(f"Pipeline Config: {pipeline_config_json}")
    
    print(f"\n{'='*60}")
    print(f"✓ Parameters Retrieved Successfully")
    print(f"  Job ID: {job_id}")
    print(f"  Run ID: {run_id}")
    # print(f"  Task Run ID: {task_run_id}")
    print(f"{'='*60}\n")
    
except Exception as e:
    logger.error(f"Failed to retrieve widget parameters: {str(e)}")
    raise RuntimeError(f"Widget parameter retrieval failed: {str(e)}") from e

# COMMAND ----------

def execute_with_retry(func, max_retries: int = DQConfig.MAX_RETRIES, 
                       delay: int = DQConfig.RETRY_DELAY_SECONDS, *args, **kwargs):
    """
    Execute a function with retry logic.
    
    Args:
        func: Function to execute
        max_retries: Maximum number of retry attempts
        delay: Delay between retries in seconds
        *args, **kwargs: Arguments to pass to the function
    
    Returns:
        Function result
    
    Raises:
        Exception: If all retries fail
    """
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
    """
    Aggregate statistics from dq_table_run_log for a specific run.
    
    This replaces the in-memory dq_run_stats used in the monolithic notebook.
    Since foreach runs each table independently, we must query the database
    to aggregate results from all iterations.
    
    Args:
        run_id: The run ID to aggregate statistics for
        table_run_log: Table name for dq_table_run_log
    
    Returns:
        Dictionary with aggregated statistics
    """
    if table_run_log is None:
        table_run_log = DQConfig.DQ_TABLE_RUN_LOG_TABLE
    
    logger.info(f"Aggregating statistics for run_id: {run_id}")
    
    try:
        # Query to aggregate statistics from all table runs
        aggregate_query = f"""
        SELECT 
            COUNT(*) as total_tables,
            SUM(CASE WHEN check_exception_count > 0 THEN 1 ELSE 0 END) as tables_error,
            SUM(CASE WHEN row_error_count > 0 AND check_exception_count = 0 THEN 1 ELSE 0 END) as tables_failed,
            SUM(CASE WHEN row_error_count = 0 AND check_exception_count = 0 THEN 1 ELSE 0 END) as tables_success,
            SUM(row_error_count) as total_errors,
            SUM(row_warn_count) as total_warnings,
            MIN(check_start_ts) as run_start_time,
            MAX(check_end_ts) as run_end_time
        FROM {table_run_log}
        WHERE run_id = '{run_id}'
        """
        
        result = spark.sql(aggregate_query).collect()[0]
        
        stats = {
            'total_tables': result['total_tables'] or 0,
            'tables_error': result['tables_error'] or 0,
            'tables_failed': result['tables_failed'] or 0,
            'tables_success': result['tables_success'] or 0,
            'total_errors': result['total_errors'] or 0,
            'total_warnings': result['total_warnings'] or 0,
            'run_start_time': result['run_start_time'],
            'run_end_time': result['run_end_time'],
            'error_messages': []
        }
        
        # Get error messages from tables with exceptions
        error_query = f"""
        SELECT 
            CONCAT(catalog_name, '.', schema_name, '.', table_name) as table_name
        FROM {table_run_log}
        WHERE run_id = '{run_id}'
          AND check_exception_count > 0
        """
        
        error_tables = spark.sql(error_query).collect()
        stats['error_messages'] = [f"Exception in table: {row['table_name']}" for row in error_tables]
        
        logger.info(f"Aggregated stats: {stats}")
        return stats
        
    except Exception as e:
        logger.error(f"Failed to aggregate statistics: {str(e)}")
        raise


print("✓ Helper functions defined")

# COMMAND ----------

def finalize_dq_run_header(job_id: str, run_id: str,
                           stats: Dict[str, Any], target_table: str = None) -> Tuple[bool, str]:
    """
    Finalize DQ run header at the end of the pipeline.
    Updates the existing record in the database with final statistics from all table checks.
    
    Args:
        job_id: Databricks job ID (used to identify the record)
        run_id: Unique run identifier (used to identify the record)
        stats: Aggregated statistics dictionary
        target_table: Fully qualified table name for dq_run_header
    
    Returns:
        tuple: (success: bool, message: str)
    """
    if target_table is None:
        target_table = DQConfig.DQ_RUN_HEADER_TABLE
    
    try:
        if not run_id or not job_id:
            raise ValueError("run_id and job_id are required")
        
        run_end_time = datetime.now()
        load_dttm = datetime.now()
        
        # Calculate execution time
        execution_time_seconds = None
        if stats.get('run_start_time') and stats.get('run_end_time'):
            execution_time_seconds = (stats['run_end_time'] - stats['run_start_time']).total_seconds()
        
        # Determine overall status
        if stats['tables_error'] > 0:
            overall_status = 'ERROR'
        elif stats['tables_failed'] > 0:
            overall_status = 'FAIL'
        else:
            overall_status = 'PASS'
        
        # Compile error messages
        message = None
        if stats['error_messages']:
            message = '; '.join(stats['error_messages'][:5])
            if len(stats['error_messages']) > 5:
                message += f" ... and {len(stats['error_messages']) - 5} more errors"
            # Escape single quotes for SQL
            message = message.replace("'", "''")
        
        # Build MERGE query with proper escaping
        update_query = f"""
        MERGE INTO {target_table} AS target
        USING (
            SELECT 
                '{job_id}' AS job_id,
                '{run_id}' AS run_id,
                CAST('{run_end_time}' AS TIMESTAMP) AS run_end_time,
                '{overall_status}' AS status,
                {stats['total_tables']} AS total_tables,
                {stats['tables_success']} AS tables_success,
                {stats['tables_failed']} AS tables_failed,
                {stats['tables_error']} AS tables_error,
                {f"'{message}'" if message else 'NULL'} AS message,
                CAST('{load_dttm}' AS TIMESTAMP) AS load_dttm
        ) AS source
        ON target.job_id = source.job_id AND target.run_id = source.run_id
        WHEN MATCHED THEN UPDATE SET
            target.run_end_time = source.run_end_time,
            target.status = source.status,
            target.total_tables = source.total_tables,
            target.tables_success = source.tables_success,
            target.tables_failed = source.tables_failed,
            target.tables_error = source.tables_error,
            target.message = source.message,
            target.load_dttm = source.load_dttm
        """
        
        logger.info("Executing finalization MERGE query")
        execute_with_retry(spark.sql, max_retries=3, delay=2, sqlQuery=update_query)
        
        logger.info(f"DQ run finalized: {overall_status} - {stats['total_tables']} tables processed")
        
        return True, "Run header finalized successfully"
        
    except Exception as e:
        error_msg = f"Failed to finalize DQ run header: {str(e)}"
        logger.error(error_msg)
        return False, error_msg


print("✓ Finalization function defined")

# COMMAND ----------

# Main Execution: Aggregate statistics and finalize DQ run header
try:
    logger.info("Starting DQ run finalization")
    print(f"\n{'='*80}")
    print("FINALIZING DQ RUN")
    print(f"{'='*80}\n")
    
    # Step 1: Aggregate statistics from dq_table_run_log
    print("Step 1: Aggregating statistics from table run log...")
    dq_run_stats = aggregate_run_statistics(run_id, DQConfig.DQ_TABLE_RUN_LOG_TABLE)
    
    print(f"  ✓ Total tables processed: {dq_run_stats['total_tables']}")
    print(f"  ✓ Tables success: {dq_run_stats['tables_success']}")
    print(f"  ✓ Tables failed: {dq_run_stats['tables_failed']}")
    print(f"  ✓ Tables error: {dq_run_stats['tables_error']}")
    
    # Step 2: Calculate execution metrics
    print("\nStep 2: Calculating execution metrics...")
    if dq_run_stats.get('run_start_time') and dq_run_stats.get('run_end_time'):
        total_execution_time = (dq_run_stats['run_end_time'] - dq_run_stats['run_start_time']).total_seconds()
        avg_time_per_table = total_execution_time / dq_run_stats['total_tables'] if dq_run_stats['total_tables'] > 0 else 0
    else:
        total_execution_time = 0
        avg_time_per_table = 0
    
    print(f"  ✓ Total execution time: {total_execution_time:.2f} seconds")
    print(f"  ✓ Average time per table: {avg_time_per_table:.2f} seconds")
    
    # Step 3: Finalize the run header
    print("\nStep 3: Finalizing DQ run header...")
    success, message = finalize_dq_run_header(
        job_id=job_id,
        run_id=run_id,
        # task_run_id=task_run_id,
        stats=dq_run_stats,
        target_table=DQConfig.DQ_RUN_HEADER_TABLE
    )
    
    if not success:
        raise RuntimeError(f"Failed to finalize run header: {message}")
    
    print(f"  ✓ {message}")
    
    # Determine final status
    if dq_run_stats['tables_error'] > 0:
        final_status = 'ERROR'
        status_icon = '✗'
    elif dq_run_stats['tables_failed'] > 0:
        final_status = 'FAIL'
        status_icon = '✗'
    else:
        final_status = 'PASS'
        status_icon = '✓'
    
    logger.info(f"DQ run finalized successfully: {final_status}")
    
except Exception as e:
    error_msg = f"Critical error in pipeline finalization: {str(e)}"
    logger.error(error_msg)
    
    print(f"\n{'='*80}")
    print(f"✗ FINALIZATION ERROR")
    print(f"{'='*80}")
    print(f"Error: {str(e)}\n")
    
    # Set error values for exit
    final_status = 'ERROR'
    status_icon = '✗'
    total_execution_time = 0
    dq_run_stats = {
        'total_tables': 0,
        'tables_success': 0,
        'tables_failed': 0,
        'tables_error': 0,
        'error_messages': [str(e)]
    }
    
    # Re-raise to mark the job as failed
    raise RuntimeError(error_msg) from e