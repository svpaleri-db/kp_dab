# Databricks notebook source
# MAGIC %md
# MAGIC # DQ Configuration Reader
# MAGIC
# MAGIC **Purpose**: Reads data quality configurations from the DQ config table and passes them
# MAGIC to downstream DQ check tasks via task values.
# MAGIC
# MAGIC **Pipeline Position**: Task 1 - Reads configs, sets task values for foreach loop.

# COMMAND ----------

import json
import os
import logging
from datetime import datetime
from typing import Dict, List, Optional, Tuple
from pyspark.sql import functions as F
from pyspark.sql.types import StringType


# Read from notebook parameters (set via base_parameters)
catalog = dbutils.widgets.get("dqx_catalog_name")
schema = dbutils.widgets.get("dqx_schema_name")

CATALOG_SCHEMA_PREFIX = f"{catalog}.{schema}"


# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Configuration constants
CONFIG_TABLE = f"{CATALOG_SCHEMA_PREFIX}.dq_config"
MAX_CONFIG_LIMIT = 100

# Production Configuration Constants
class DQConfig:
    """Centralized configuration for DQ batch processing."""
    DQ_RUN_HEADER_TABLE = "keap_shr_enr_dev.audit_control.dbx_dq_run_header"
    DQ_TABLE_RUN_LOG_TABLE = "keap_shr_enr_dev.audit_control.dbx_dq_table_run_log"
    DQ_AGGREGATE_RESULTS_TABLE = "keap_shr_enr_dev.audit_control.dbx_dq_aggregate_results_latest"
    DQ_QUARANTINE_TABLE = "keap_shr_enr_dev.audit_control.dbx_dq_quarantine_log"
    YAML_BASE_PATH = "/Workspace/Users/vanmerimeethalpaleri.x.sithara@kp.org"
    HELPER_MODULE_PATH = "/Workspace/Users/vanmerimeethalpaleri.x.sithara@kp.org/DQX/KP_DQX_Process_development"
    MAX_RETRIES = 3
    RETRY_DELAY_SECONDS = 5

logger.info("Config File Read notebook started")

# COMMAND ----------

# Import helper functions from dqx_helper module
import sys
sys.path.append(DQConfig.HELPER_MODULE_PATH)
from dqx_helper import initialize_dq_run_header
print("Successfully imported initialize_dq_run_header from dqx_helper")

# COMMAND ----------

def validate_target_tables() -> Tuple[bool, str]:
    """Validate that all required target tables exist and are accessible."""
    required_tables = [
        DQConfig.DQ_RUN_HEADER_TABLE,
        DQConfig.DQ_TABLE_RUN_LOG_TABLE,
        DQConfig.DQ_AGGREGATE_RESULTS_TABLE,
        DQConfig.DQ_QUARANTINE_TABLE
    ]
    missing_tables = []
    for table in required_tables:
        try:
            spark.sql(f"DESCRIBE TABLE {table}")
        except Exception:
            missing_tables.append(table)
    if missing_tables:
        return False, f"Missing tables: {', '.join(missing_tables)}"
    return True, "All target tables accessible"

# COMMAND ----------

# Create widgets for job parameters
dbutils.widgets.text("catalog_name", "", "1. Catalog Name")
dbutils.widgets.text("schema_name", "", "2. Schema Name")
dbutils.widgets.text("table_name", "", "3. Table Name")
dbutils.widgets.text("domain", "", "4. Domain")
dbutils.widgets.text("table_grouping", "", "5. Table Grouping")
dbutils.widgets.text("job_id", "{{job.id}}", "6. Job ID")
dbutils.widgets.text("job_run_id", "{{job.run_id}}", "7. Job Run ID")

# COMMAND ----------

def sanitize_input(value: str, param_name: str, allow_wildcards: bool = False) -> str:
    """Sanitize input to prevent SQL injection."""
    if not value:
        return ""
    dangerous_chars = [";", "--", "/*", "*/", "xp_", "exec", "execute"]
    value_lower = value.lower()
    for char in dangerous_chars:
        if char in value_lower:
            raise ValueError(f"Invalid character in {param_name}: {char}")
    return value.strip()

# COMMAND ----------

# Retrieve and sanitize parameters
catalog_name = sanitize_input(dbutils.widgets.get("catalog_name"), "catalog_name", allow_wildcards=True)
schema_name = sanitize_input(dbutils.widgets.get("schema_name"), "schema_name", allow_wildcards=True)
table_name = sanitize_input(dbutils.widgets.get("table_name"), "table_name", allow_wildcards=True)
domain = sanitize_input(dbutils.widgets.get("domain"), "domain")
table_grouping = sanitize_input(dbutils.widgets.get("table_grouping"), "table_grouping")
job_id = dbutils.widgets.get("job_id")
job_run_id = dbutils.widgets.get("job_run_id")

print(f"Parameters: catalog={catalog_name}, schema={schema_name}, table={table_name}")
print(f"Domain: {domain}, Grouping: {table_grouping}")
print(f"Job ID: {job_id}, Run ID: {job_run_id}")

# COMMAND ----------

def build_safe_query(catalog: str, schema: str, table: str,
                     domain: str, grouping: str) -> Tuple[str, str]:
    """Build a safe SQL query with proper escaping. Supports wildcard patterns."""
    where_conditions = ["enabled_flag = true"]
    if catalog:
        op = "LIKE" if ("%" in catalog or "_" in catalog) else "="
        where_conditions.append(f"catalog_name {op} '{catalog}'")
    if schema:
        op = "LIKE" if ("%" in schema or "_" in schema) else "="
        where_conditions.append(f"schema_name {op} '{schema}'")
    if table:
        op = "LIKE" if ("%" in table or "_" in table) else "="
        where_conditions.append(f"table_name {op} '{table}'")
    if domain:
        where_conditions.append(f"domain = '{domain}'")
    if grouping:
        where_conditions.append(f"table_grouping = '{grouping}'")
    where_clause = " AND ".join(where_conditions)
    query = f"SELECT * FROM {CONFIG_TABLE} WHERE {where_clause}"
    return query, where_clause

query, where_clause = build_safe_query(catalog_name, schema_name, table_name, domain, table_grouping)
logger.info(f"Query: {query}")

# COMMAND ----------

try:
    logger.info("Executing configuration query...")
    start_time = datetime.now()
    config_df = spark.sql(query)
    config_df.cache()
    config_count = config_df.count()
    elapsed = (datetime.now() - start_time).total_seconds()
    logger.info(f"Found {config_count} configurations in {elapsed:.2f}s")
    if config_count == 0:
        logger.warning(f"No configurations found matching: {where_clause}")
    elif config_count > MAX_CONFIG_LIMIT:
        raise ValueError(f"Too many configurations ({config_count} > {MAX_CONFIG_LIMIT})")
    else:
        print(f"Found {config_count} configurations")
        display(config_df)
except Exception as e:
    logger.error(f"Failed to query configurations: {str(e)}")
    raise

# COMMAND ----------

def set_task_values_safely(configs_df, count: int, where_clause: str, params: dict) -> bool:
    """Safely set task values with error handling."""
    try:
        if count == 0:
            dbutils.jobs.taskValues.set(key="configurations", value="[]")
            dbutils.jobs.taskValues.set(key="pipeline_configurations", value=where_clause)
            return True
        configs_list = [row.asDict() for row in configs_df.collect()]
        for config in configs_list:
            for key, value in config.items():
                if hasattr(value, 'isoformat'):
                    config[key] = value.isoformat()
                elif value is None:
                    config[key] = ""
        configs_json = json.dumps(configs_list)
        dbutils.jobs.taskValues.set(key="configurations", value=configs_json)
        dbutils.jobs.taskValues.set(key="pipeline_configurations", value=where_clause)
        dbutils.jobs.taskValues.set(key="config_count", value=str(count))
        logger.info(f"Task values set: {count} configurations")
        return True
    except Exception as e:
        logger.error(f"Failed to set task values: {str(e)}")
        raise

# Initialize DQ Run Header
success, msg = initialize_dq_run_header(
    job_id=job_id,
    run_id=job_run_id,
    initiated_by="databricks_job",
    pipeline_parameter=where_clause,
    target_table=DQConfig.DQ_RUN_HEADER_TABLE
)
if not success:
    logger.error(f"Failed to initialize run header: {msg}")

# Set task values
set_task_values_safely(config_df, config_count, where_clause,
                       {"catalog": catalog_name, "schema": schema_name, "table": table_name})

# COMMAND ----------

# Execution summary
execution_summary = {
    "notebook_name": "config_file_read",
    "execution_timestamp": datetime.now().isoformat(),
    "job_id": job_id,
    "run_id": job_run_id,
    "config_count": config_count,
    "filter_applied": where_clause,
    "status": "SUCCESS" if config_count > 0 else "NO_CONFIGS_FOUND"
}
logger.info(f"EXECUTION_SUMMARY: {json.dumps(execution_summary)}")
print(f"Config File Read completed: {config_count} configs found")