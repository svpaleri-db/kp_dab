# Databricks notebook source
# MAGIC %md
# MAGIC # Run DQ Checks - Single Table (Interactive)
# MAGIC
# MAGIC **Purpose**: Execute data quality checks for a single table interactively.
# MAGIC Results are displayed in the notebook rather than written to tracking tables.
# MAGIC
# MAGIC **Parameters** (via widgets):
# MAGIC - catalog_name, schema_name, table_name, yaml_path

# COMMAND ----------

# Install DQX library
%pip install databricks-labs-dqx -q
dbutils.library.restartPython()

# COMMAND ----------

import json
import logging
import uuid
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

# Initialize DQX engine
ws = WorkspaceClient()
dq_engine = DQEngine(ws)
print("DQX engine initialized")

# COMMAND ----------

# Import helper functions
import sys
HELPER_MODULE_PATH = "/Workspace/Users/vanmerimeethalpaleri.x.sithara@kp.org/DQX/KP_DQX_Process_development"
sys.path.append(HELPER_MODULE_PATH)
from dqx_helper import check_table_or_view_exists_and_permissions
print("Successfully imported helper functions")

# COMMAND ----------

# Create widgets for input parameters
dbutils.widgets.text("catalog_name", "", "Catalog Name")
dbutils.widgets.text("schema_name", "", "Schema Name")
dbutils.widgets.text("table_name", "", "Table Name")
dbutils.widgets.text("yaml_path", "", "YAML Path (full workspace path)")

# COMMAND ----------

# Retrieve and validate parameters
catalog_name = dbutils.widgets.get("catalog_name")
schema_name = dbutils.widgets.get("schema_name")
table_name = dbutils.widgets.get("table_name")
yaml_path = dbutils.widgets.get("yaml_path")

run_id = str(uuid.uuid4())
job_id = "interactive_run"

required_fields = {
    'catalog_name': catalog_name,
    'schema_name': schema_name,
    'table_name': table_name,
    'yaml_path': yaml_path
}
missing_fields = [field for field, value in required_fields.items() if not value]
if missing_fields:
    raise ValueError(f"Missing required parameters: {', '.join(missing_fields)}")

full_table_name = f"{catalog_name}.{schema_name}.{table_name}"
print(f"Table: {full_table_name}")
print(f"YAML: {yaml_path}")
print(f"Run ID: {run_id}")

# COMMAND ----------

def validate_table_name(table_name: str) -> bool:
    """Validate table name to prevent SQL injection."""
    if not table_name:
        return False
    dangerous_patterns = ['--', ';', '/*', '*/', 'DROP', 'DELETE', 'INSERT', 'UPDATE', 'EXEC']
    table_upper = table_name.upper()
    for pattern in dangerous_patterns:
        if pattern in table_upper:
            return False
    parts = table_name.split('.')
    if len(parts) != 3:
        return False
    return True

# COMMAND ----------

# Main DQ Check Execution
table_start_time = datetime.now()
check_passed = None
error_message = None

try:
    logger.info(f"Starting DQ checks for table: {full_table_name}")

    # Step 1: Validate table
    if not validate_table_name(full_table_name):
        raise ValueError(f"Invalid table name: {full_table_name}")
    if not check_table_or_view_exists_and_permissions(full_table_name):
        raise PermissionError(f"Table not accessible: {full_table_name}")
    print("Table accessible")

    # Step 2: Load YAML checks
    checks_config = WorkspaceFileChecksStorageConfig(yaml_path)
    checks = dq_engine.load_checks_from_workspace_file(checks_config)
    print(f"Loaded {len(checks)} checks")

    # Step 3: Execute DQ checks
    input_df = spark.table(full_table_name)
    row_count = input_df.count()
    print(f"Table row count: {row_count}")

    valid_df, quarantine_df = dq_engine.apply_checks_by_metadata(input_df, checks)
    error_count = quarantine_df.filter(col("_errors").isNotNull()).count()
    warning_count = quarantine_df.filter(col("_warnings").isNotNull()).count()
    check_passed = (error_count == 0)

    print(f"Results: {error_count} errors, {warning_count} warnings")
    print(f"Check Passed: {check_passed}")

    # Display quarantine records
    if error_count > 0 or warning_count > 0:
        print("\nQuarantine Records:")
        display(quarantine_df)

    # Generate SQL for checks
    from dqx_helper import generate_sql_df
    sql_df = generate_sql_df(checks, full_table_name)
    print("\nGenerated SQL for checks:")
    display(sql_df)

except Exception as e:
    error_message = str(e)
    logger.error(f"DQ check failed: {error_message}")
    print(f"ERROR: {error_message}")

# COMMAND ----------

# Summary
table_end_time = datetime.now()
total_duration = (table_end_time - table_start_time).total_seconds()

if error_message:
    status = "ERROR"
elif check_passed is False:
    status = "FAIL"
else:
    status = "PASS"

print(f"DQ CHECK COMPLETED: {status}")
print(f"  Table: {full_table_name}")
print(f"  Run ID: {run_id}")
print(f"  Execution Time: {total_duration:.2f}s")
if error_message:
    print(f"  Error: {error_message[:200]}")
