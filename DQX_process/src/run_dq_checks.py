# Databricks notebook source
# MAGIC %md
# MAGIC # Run DQ Checks
# MAGIC
# MAGIC **Purpose**: Execute data quality checks for a single table configuration.
# MAGIC Called by the foreach loop task, receiving one table configuration per iteration.
# MAGIC
# MAGIC **Operations**:
# MAGIC 1. Validate table exists and is accessible
# MAGIC 2. Load YAML checks from workspace
# MAGIC 3. Execute DQ checks using DQEngine
# MAGIC 4. Write results to dq_table_run_log, dq_aggregate_results, dq_quarantine_log
# MAGIC 5. Exit with status JSON

# COMMAND ----------

# Install DQX library
%pip install databricks-labs-dqx -q
dbutils.library.restartPython()

# COMMAND ----------

import json
import logging
import time
from datetime import datetime, timezone
from typing import Optional, Tuple
from pyspark.sql import functions as F
from pyspark.sql.functions import col

from databricks.sdk import WorkspaceClient
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.config import WorkspaceFileChecksStorageConfig

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Production Configuration Constants
class DQConfig:
    """Centralized configuration for DQ batch processing."""
    DQ_RUN_HEADER_TABLE = "sithara_vp.dqx.dbx_dq_run_header"
    DQ_TABLE_RUN_LOG_TABLE = "sithara_vp.dqx.dqx_dq_table_run_log"
    DQ_AGGREGATE_RESULTS_TABLE = "sithara_vp.dqx.dq_aggregate_results"
    DQ_QUARANTINE_TABLE = "sithara_vp.dqx.dq_quarantine_log"
    YAML_BASE_PATH = "/Workspace/Users/sithara.vanmerimeethal@databricks.com/kp_dab/DQX_process/src/dq_yaml_file"
    HELPER_MODULE_PATH = "/Workspace/Users/sithara.vanmerimeethal@databricks.com/kp_dab/DQX_process/src"
    MAX_RETRIES = 3
    RETRY_DELAY_SECONDS = 5

# Initialize DQX engine
ws = WorkspaceClient()
dq_engine = DQEngine(ws)
logger.info("DQX engine initialized")

# COMMAND ----------

# Import helper functions from dqx_helper module
import sys
sys.path.append(DQConfig.HELPER_MODULE_PATH)

from dqx_helper import (
    transform_quarantine_for_tracking,
    append_to_dq_table_run_log,
    write_to_dq_aggregate_results,
    check_table_or_view_exists_and_permissions,
    generate_sql_df
)

print("✓ Successfully imported helper functions from dqx_helper")

# COMMAND ----------

# Create widgets to receive parameters from foreach loop
try:
    dbutils.widgets.text("config_id", "", "Config ID")
    dbutils.widgets.text("catalog_name", "", "Catalog Name")
    dbutils.widgets.text("schema_name", "", "Schema Name")
    dbutils.widgets.text("table_name", "", "Table Name")
    dbutils.widgets.text("domain", "", "Domain")
    dbutils.widgets.text("table_grouping", "", "Table Grouping")
    dbutils.widgets.text("run_frequency", "", "Run Frequency")
    dbutils.widgets.text("yaml_path", "", "YAML Path")
    dbutils.widgets.text("owner_team", "", "Owner Team")
    dbutils.widgets.text("enabled_flag", "true", "Enabled Flag")
    dbutils.widgets.text("job_id", "", "Job ID")
    dbutils.widgets.text("job_run_id", "", "Job Run ID")
    # dbutils.widgets.text("task_run_id", "", "Task Run ID")
    dbutils.widgets.text("pipeline_configurations", "", "Pipeline Config")

    logger.info("Widgets created successfully for foreach loop parameters")
    print("✓ Widgets created to receive config from foreach loop")
except Exception as e:
    logger.warning(f"Widget creation warning: {str(e)}")
    print(f"⚠ Widget warning: {str(e)}")

# COMMAND ----------

# Retrieve and validate widget parameters
try:
    logger.info("Retrieving configuration from foreach loop widgets")
    
    # Read individual config parameters from widgets
    config_id = dbutils.widgets.get("config_id")
    catalog_name = dbutils.widgets.get("catalog_name")
    schema_name = dbutils.widgets.get("schema_name")
    table_name = dbutils.widgets.get("table_name")
    domain = dbutils.widgets.get("domain")
    table_grouping = dbutils.widgets.get("table_grouping")
    run_frequency = dbutils.widgets.get("run_frequency")
    yaml_path = dbutils.widgets.get("yaml_path")
    owner_team = dbutils.widgets.get("owner_team")
    enabled_flag_str = dbutils.widgets.get("enabled_flag")
    job_id = dbutils.widgets.get("job_id")
    job_run_id = dbutils.widgets.get("job_run_id")
    # task_run_id = dbutils.widgets.get("task_run_id")
    pipeline_config_json = dbutils.widgets.get("pipeline_configurations")

    # # Use job_run_id as run_id (same as initialization notebook)
    # run_id = job_run_id

    # Validate required fields
    required_fields = {
        'catalog_name': catalog_name,
        'schema_name': schema_name,
        'table_name': table_name,
        'yaml_path': yaml_path,
        'job_id': job_id,
        'job_run_id': job_run_id
    }
    
    missing_fields = [field for field, value in required_fields.items() if not value]
    
    if missing_fields:
        raise ValueError(f"Missing required widget parameters: {', '.join(missing_fields)}")
    
    # Parse enabled_flag
    enabled_flag = enabled_flag_str.lower() in ['true', '1', 'yes']
    
    # Build full table name
    full_table_name = f"{catalog_name}.{schema_name}.{table_name}"
    
    logger.info(f"Processing table: {full_table_name}")
    logger.info(f"Job ID: {job_id}, Run ID: {job_run_id}")
    
    print(f"\n{'='*80}")
    print(f"✓ Configuration Retrieved from Foreach Loop")
    print(f"  Table: {full_table_name}")
    print(f"  Domain: {domain}")
    print(f"  Table Grouping: {table_grouping}")
    print(f"  YAML Path: {yaml_path}")
    print(f"  Job ID: {job_id}")
    print(f"  Run ID: {job_run_id}")
    print(f"{'='*80}\n")
    
except Exception as e:
    logger.error(f"Failed to retrieve config from widgets: {str(e)}")
    raise RuntimeError(f"Widget parameter retrieval failed: {str(e)}") from e

# COMMAND ----------

def validate_table_name(table_name: str) -> bool:
    """
    Validate table name to prevent SQL injection.
    
    Args:
        table_name: Fully qualified table name
    
    Returns:
        True if valid, False otherwise
    """
    if not table_name:
        return False
    
    # Check for dangerous patterns
    dangerous_patterns = ['--', ';', '/*', '*/', 'DROP', 'DELETE', 'INSERT', 'UPDATE', 'EXEC']
    table_upper = table_name.upper()
    
    for pattern in dangerous_patterns:
        if pattern in table_upper:
            logger.error(f"Dangerous pattern '{pattern}' detected in table name: {table_name}")
            return False
    
    # Validate format: catalog.schema.table
    parts = table_name.split('.')
    if len(parts) != 3:
        logger.error(f"Invalid table name format: {table_name}. Expected: catalog.schema.table")
        return False
    
    return True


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


print("✓ Helper functions defined")

# COMMAND ----------

# Main DQ Check Execution
table_start_time = datetime.now()
table_check_start_ts = datetime.now()
check_exception_count = 0
dq_check_results = []
check_passed = None
error_message = None

try:
    logger.info(f"Starting DQ checks for table: {full_table_name}")
    print(f"\nProcessing table: {full_table_name}")
    print(f"  Domain: {domain} | Grouping: {table_grouping}")
    
    # Step 1: Validate table name format and check accessibility
    try:
        if not validate_table_name(full_table_name):
            raise ValueError(f"Invalid table name: {full_table_name}")

        print("  Checking table accessibility...")
        if not check_table_or_view_exists_and_permissions(full_table_name):
            raise PermissionError(f"Table or view not accessible or insufficient permissions: {full_table_name}")
        print("  ✓ Table accessible")
    except Exception as e:
        logger.error(f"Table validation/access error: {str(e)}")
        error_message = str(e)
        check_exception_count = 1
        table_check_end_ts = datetime.now()
        dq_check_results.append({
            "run_id": job_run_id,
            "job_id": job_id,
            "catalog_name": catalog_name,
            "schema_name": schema_name,
            "table_name": table_name,
            "yaml_filename_path": yaml_path,
            "check_count": 0,
            "row_count": 0,
            "error_count": 0,
            "warning_count": 0,
            "check_error_count": 0,
            "check_warn_count": 0,
            "table_check_start_ts": table_check_start_ts,
            "check_exception_count": check_exception_count,
            "table_check_end_ts": table_check_end_ts,
            "message": error_message
        })
        try:
            dq_check_results_df = spark.createDataFrame(dq_check_results)
            append_to_dq_table_run_log(dq_check_results_df)
            print("  ✓ Error logged to run log")
        except Exception as log_error:
            logger.error(f"Failed to log error to run log: {str(log_error)}")
        raise
    
    # Step 3: Construct YAML file path and load checks
    yaml_filename_path = f"{DQConfig.YAML_BASE_PATH}{yaml_path}"
    logger.info(f"YAML file: {yaml_filename_path}")
    print(f"  Loading checks from: {yaml_filename_path}")
    
    checks_config = WorkspaceFileChecksStorageConfig(yaml_filename_path)
    checks = dq_engine.load_checks(checks_config)
    check_count = len(checks)
    print(f"  ✓ Loaded {check_count} DQ check(s)")
    logger.info(f"Loaded {check_count} checks from YAML")
    
    #step 3.1: Create the sql corresponding to dq rules
    sql_df = generate_sql_df(checks, full_table_name)
    sql_df = sql_df.drop("check_function")

    # Step 4: Read input table
    print("  Reading input table...")
    input_df = spark.read.table(full_table_name)
    row_count = input_df.count()
    print(f"  ✓ Table rows: {row_count:,}")
    logger.info(f"Table row count: {row_count}")
    
    # Step 5: Execute quality checks
    print("  Executing DQ checks...")
    result_df = dq_engine.apply_checks_by_metadata(input_df, checks=checks)
    
    # Step 6: Count errors and warnings
    error_count = result_df.filter(F.col("_errors").isNotNull()).count()
    warning_count = result_df.filter(F.col("_warnings").isNotNull()).count()
    
    print(f"  ✓ Errors: {error_count} | Warnings: {warning_count}")
    logger.info(f"DQ results - Errors: {error_count}, Warnings: {warning_count}")
    
    check_passed = (error_count == 0)
    
    # Step 7: Get distinct error and warning check names
    errors_exploded = result_df.filter(F.col("_errors").isNotNull()) \
        .select(F.explode(F.col("_errors")).alias("error")) \
        .select(F.col("error.name").alias("check_name")) \
        .distinct()
    check_error_count = errors_exploded.count()
    
    warnings_exploded = result_df.filter(F.col("_warnings").isNotNull()) \
        .select(F.explode(F.col("_warnings")).alias("warning")) \
        .select(F.col("warning.name").alias("check_name")) \
        .distinct()
    check_warn_count = warnings_exploded.count()
    
    # Step 8: Aggregate errors
    errors_agg = result_df \
        .select(F.explode("_errors").alias("error")) \
        .select(
            F.col("error.name").alias("check_name"),
            F.col("error.function").alias("check_function"),
            F.lit("error").alias("criticality")
        ) \
        .groupBy("check_name", "check_function", "criticality") \
        .agg(
            F.count("*").alias("row_error_count"),
            F.lit(0).cast("long").alias("row_warn_count")
        )
    
    # Step 9: Aggregate warnings
    warnings_agg = result_df \
        .select(F.explode("_warnings").alias("warning")) \
        .select(
            F.col("warning.name").alias("check_name"),
            F.col("warning.function").alias("check_function"),
            F.lit("warn").alias("criticality")
        ) \
        .groupBy("check_name", "check_function", "criticality") \
        .agg(
            F.lit(0).cast("long").alias("row_error_count"),
            F.count("*").alias("row_warn_count")
        )
    
    # Step 10: Union and enrich results
    combined_agg = errors_agg.unionByName(warnings_agg) \
        .withColumn("row_count", F.lit(row_count).cast("long")) \
        .withColumn("row_pass_count", F.col("row_count") - F.col("row_error_count") - F.col("row_warn_count")) \
        .withColumn(
            "pass_rate",
            F.when(F.col("row_count") > 0, F.round(F.col("row_pass_count") / F.col("row_count"), 3)).otherwise(F.lit(None))
        ) \
        .withColumn("run_id", F.lit(job_run_id)) \
        .withColumn("catalog_name", F.lit(catalog_name)) \
        .withColumn("schema_name", F.lit(schema_name)) \
        .withColumn("table_name", F.lit(table_name)) \
        .withColumn("exception_message", F.lit(None).cast("string")) \
        .withColumn("load_ts", F.lit(datetime.now(timezone.utc)).cast("timestamp"))
    
    # Step 10a: Add passed checks (checks with no errors or warnings)
    # Create DataFrame from checks list with check_name, check_function, criticality
    # Note: function is nested under 'check' key in the YAML structure
    checks_data = [(c['name'], c['check']['function'], c['criticality']) for c in checks]
    checks_df = spark.createDataFrame(checks_data, ["check_name", "check_function", "criticality"])

    # Get check names already in combined_agg (errors/warnings)
    existing_checks = combined_agg.select("check_name").distinct()
    
    # Filter for passed checks (not in combined_agg)
    passed_checks_df = checks_df.join(existing_checks, on="check_name", how="left_anti")
    
    # Add required columns with default values for passed checks
    passed_agg = passed_checks_df \
        .withColumn("row_count", F.lit(row_count).cast("long")) \
        .withColumn("row_error_count", F.lit(0).cast("long")) \
        .withColumn("row_warn_count", F.lit(0).cast("long")) \
        .withColumn("row_pass_count", F.col("row_count")) \
        .withColumn("pass_rate", F.when(F.col("row_count") > 0, F.round(F.col("row_pass_count") / F.col("row_count"), 3)).otherwise(F.lit(None))) \
        .withColumn("run_id", F.lit(job_run_id)) \
        .withColumn("catalog_name", F.lit(catalog_name)) \
        .withColumn("schema_name", F.lit(schema_name)) \
        .withColumn("table_name", F.lit(table_name)) \
        .withColumn("exception_message", F.lit(None).cast("string")) \
        .withColumn("load_ts", F.lit(datetime.now(timezone.utc)).cast("timestamp"))
    
    # Union passed checks with error/warning aggregations
    combined_agg = combined_agg.unionByName(passed_agg)

    # Step 11: Write aggregate results
    print("  Writing aggregate results...")
    # Combine sql_df and combined_agg on check_name
    combined_result_df = combined_agg.join(sql_df, on="check_name", how="left")

    write_to_dq_aggregate_results(combined_result_df)
    print("  ✓ Aggregate results written")
    
    


    # Step 12: End timestamp
    table_check_end_ts = datetime.now()
    table_duration = (table_check_end_ts - table_check_start_ts).total_seconds()
    
    # Step 13: Append to run log
    dq_check_results.append({
        "run_id": job_run_id,
        "job_id": job_id,
        "catalog_name": catalog_name,
        "schema_name": schema_name,
        "table_name": table_name,
        "yaml_filename_path": yaml_filename_path,
        "check_count": check_count,
        "row_count": row_count,
        "error_count": error_count,
        "warning_count": warning_count,
        "check_error_count": check_error_count,
        "check_warn_count": check_warn_count,
        "table_check_start_ts": table_check_start_ts,
        "check_exception_count": check_exception_count,
        "table_check_end_ts": table_check_end_ts,
        "message": ""
    })
    
    dq_check_results_df = spark.createDataFrame(dq_check_results)
    append_to_dq_table_run_log(dq_check_results_df)
    print("  ✓ Run log updated")
    
    # Step 14: Process quarantine records
    quarantine_df = result_df.filter((col("_errors").isNotNull()) | (col("_warnings").isNotNull()))
    quarantine_count = quarantine_df.count()
    if quarantine_count > 0:
        print(f"  Writing {quarantine_count} quarantine records...")
        transform_quarantine_for_tracking(quarantine_df, job_run_id, catalog_name, schema_name, table_name)
        print("  ✓ Quarantine records written")
    
    # Success
    print(f"\n✓ Completed in {table_duration:.2f}s")
    logger.info(f"Table {full_table_name} completed successfully in {table_duration:.2f}s")
    
except Exception as e:
    # Handle errors
    check_exception_count = 1
    table_check_end_ts = datetime.now()
    check_passed = None
    error_message = str(e)
    
    logger.error(f"Error processing table {full_table_name}: {error_message}")
    print(f"\n✗ Error: {error_message[:200]}..." if len(error_message) > 200 else f"\n✗ Error: {error_message}")
    
    # Log error to run log
    dq_check_results.append({
        "run_id": job_run_id,
        "job_id": job_id,
        "catalog_name": catalog_name,
        "schema_name": schema_name,
        "table_name": table_name,
        "yaml_filename_path": yaml_path,
        "check_count": 0,
        "row_count": 0,
        "error_count": 0,
        "warning_count": 0,
        "check_error_count": 0,
        "check_warn_count": 0,
        "table_check_start_ts": table_check_start_ts,
        "check_exception_count": check_exception_count,
        "table_check_end_ts": table_check_end_ts,
        "message": f"Error: {error_message}"
    })
    
    try:
        dq_check_results_df = spark.createDataFrame(dq_check_results)
        append_to_dq_table_run_log(dq_check_results_df)
        print("  ✓ Error logged to run log")
    except Exception as log_error:
        logger.error(f"Failed to log error to run log: {str(log_error)}")

# COMMAND ----------

# Generate exit value for job orchestration
table_end_time = datetime.now()
total_duration = (table_end_time - table_start_time).total_seconds()

# Determine status
if error_message:
    status = "ERROR"
elif check_passed is False:
    status = "FAIL"
else:
    status = "PASS"

exit_value = {
    "status": status,
    "table": full_table_name,
    "run_id": job_run_id,
    "job_id": job_id,
    "check_passed": check_passed,
    "error_message": error_message[:500] if error_message else None,
    "execution_time_seconds": round(total_duration, 2)
}

print(f"\n{'='*80}")
print(f"DQ CHECK COMPLETED: {status}")
print(f"{'='*80}")
print(f"  Table: {full_table_name}")
print(f"  Status: {status}")
print(f"  Execution Time: {total_duration:.2f}s")
print(f"{'='*80}")

logger.info(f"EXECUTION_SUMMARY: {json.dumps(exit_value)}")

# Exit with status for job orchestration
dbutils.notebook.exit(json.dumps(exit_value))