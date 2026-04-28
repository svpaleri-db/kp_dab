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
    DQ_RUN_HEADER_TABLE = "keap_shr_enr_dev.audit_control.dbx_dq_run_header"
    DQ_TABLE_RUN_LOG_TABLE = "keap_shr_enr_dev.audit_control.dbx_dq_table_run_log"
    DQ_AGGREGATE_RESULTS_TABLE = "keap_shr_enr_dev.audit_control.dbx_dq_aggregate_results_latest"
    DQ_QUARANTINE_TABLE = "keap_shr_enr_dev.audit_control.dbx_dq_quarantine_log"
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
print("Successfully imported helper functions from dqx_helper")

# COMMAND ----------

# Create widgets to receive parameters from foreach loop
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
dbutils.widgets.text("pipeline_configurations", "", "Pipeline Config")

logger.info("Widgets created for foreach iteration parameters")

# COMMAND ----------

# Retrieve and validate widget parameters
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
pipeline_config = dbutils.widgets.get("pipeline_configurations")

# Construct full table name
full_table_name = f"{catalog_name}.{schema_name}.{table_name}"
logger.info(f"Processing table: {full_table_name}")
print(f"Table: {full_table_name} | Domain: {domain} | Grouping: {table_grouping}")

# COMMAND ----------

def validate_table_name(table_name: str) -> bool:
    """Validate table name to prevent SQL injection."""
    if not table_name:
        return False
    dangerous_patterns = ['--', ';', '/*', '*/', 'DROP', 'DELETE', 'INSERT', 'UPDATE', 'EXEC']
    table_upper = table_name.upper()
    for pattern in dangerous_patterns:
        if pattern in table_upper:
            logger.error(f"Dangerous pattern '{pattern}' detected in table name: {table_name}")
            return False
    parts = table_name.split('.')
    if len(parts) != 3:
        logger.error(f"Invalid table name format: {table_name}. Expected: catalog.schema.table")
        return False
    return True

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
    print(f"Processing table: {full_table_name}")
    print(f"  Domain: {domain} | Grouping: {table_grouping}")

    # Step 1: Validate table name and accessibility
    if not validate_table_name(full_table_name):
        raise ValueError(f"Invalid table name: {full_table_name}")
    
    print("  Checking table accessibility...")
    if not check_table_or_view_exists_and_permissions(full_table_name):
        raise PermissionError(f"Table not accessible: {full_table_name}")
    print("  Table accessible")

    # Step 2: Load YAML checks
    yaml_full_path = yaml_path if yaml_path.startswith("/") else f"{DQConfig.YAML_BASE_PATH}/{yaml_path}"
    print(f"  Loading checks from: {yaml_full_path}")

    checks_config = WorkspaceFileChecksStorageConfig(yaml_full_path)
    checks = dq_engine.load_checks_from_workspace_file(checks_config)
    check_count = len(checks)
    print(f"  Loaded {check_count} checks")

    # Step 3: Execute DQ checks
    print("  Running DQ checks...")
    input_df = spark.table(full_table_name)
    row_count = input_df.count()

    valid_df, quarantine_df = dq_engine.apply_checks_by_metadata(input_df, checks)

    error_count = quarantine_df.filter(col("_errors").isNotNull()).count()
    warning_count = quarantine_df.filter(col("_warnings").isNotNull()).count()

    check_passed = (error_count == 0)
    print(f"  Results: {row_count} rows, {error_count} errors, {warning_count} warnings")

    # Step 4: Write results
    table_check_end_ts = datetime.now()

    # Generate SQL representations
    sql_df = generate_sql_df(checks, full_table_name)

    # Write aggregate results
    from pyspark.sql.functions import lit, current_timestamp
    agg_df = sql_df.withColumn("run_id", lit(job_run_id)) \
                   .withColumn("job_id", lit(job_id)) \
                   .withColumn("catalog_name", lit(catalog_name)) \
                   .withColumn("schema_name", lit(schema_name)) \
                   .withColumn("table_name", lit(table_name)) \
                   .withColumn("load_ts", current_timestamp())
    write_to_dq_aggregate_results(agg_df)

    # Write quarantine records
    if error_count > 0 or warning_count > 0:
        transform_quarantine_for_tracking(quarantine_df, job_run_id, catalog_name, schema_name, table_name)

    # Write table run log
    from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType
    run_log_data = [(
        job_run_id, job_id, catalog_name, schema_name, table_name,
        yaml_full_path, check_count, row_count, error_count, warning_count,
        0, 0, table_check_start_ts, table_check_end_ts, datetime.now(), None
    )]
    run_log_schema = StructType([
        StructField("run_id", StringType()), StructField("job_id", StringType()),
        StructField("catalog_name", StringType()), StructField("schema_name", StringType()),
        StructField("table_name", StringType()), StructField("yaml_filename_path", StringType()),
        StructField("check_count", IntegerType()), StructField("row_count", IntegerType()),
        StructField("error_count", IntegerType()), StructField("warning_count", IntegerType()),
        StructField("check_error_count", IntegerType()), StructField("check_exception_count", IntegerType()),
        StructField("table_check_start_ts", TimestampType()), StructField("table_check_end_ts", TimestampType()),
        StructField("load_ts", TimestampType()), StructField("message", StringType())
    ])
    run_log_df = spark.createDataFrame(run_log_data, run_log_schema)
    append_to_dq_table_run_log(run_log_df)

    print(f"  Results written to tracking tables")

except Exception as e:
    error_message = str(e)
    logger.error(f"DQ check failed for {full_table_name}: {error_message}")
    check_exception_count = 1

# COMMAND ----------

# Generate exit value for job orchestration
table_end_time = datetime.now()
total_duration = (table_end_time - table_start_time).total_seconds()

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

print(f"DQ CHECK COMPLETED: {status} | {full_table_name} | {total_duration:.2f}s")
dbutils.notebook.exit(json.dumps(exit_value))