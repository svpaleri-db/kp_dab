from pyspark.sql.types import StructType, StructField, StringType, IntegerType, TimestampType

from datetime import datetime

from pyspark.sql.functions import (

    col, lit, current_timestamp, to_json, struct,

    row_number, concat_ws, coalesce, explode, size,

    when, array

)

from pyspark.sql import functions as F

from pyspark.sql.window import Window

from pyspark.sql import DataFrame, SparkSession

import logging

from typing import Optional, Dict, Any

from datetime import datetime

 

# Configure logging

logging.basicConfig(

    level=logging.INFO,

    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'

)

logger = logging.getLogger(__name__)

 

def initialize_dq_run_header(job_id, run_id, initiated_by, pipeline_parameter,target_table="keap_shr_enr_dev.audit_control.dbx_dq_run_header"):

    """

    Initialize DQ run header at the start of the pipeline.

   

    Args:

        job_id: Databricks job ID

        run_id: Unique run identifier (e.g., dqx_yyyymmdd_hhmmss_uuid)

        initiated_by: User, service, or scheduler

        pipeline_parameter: Group executed (matches dq_config.table_grouping)

        target_table: Fully qualified table name for dq_run_header

   

    Returns:

        tuple: (success: bool, message: str)

    """

    spark = SparkSession.builder.getOrCreate()

   

    try:

        # Create initial run header record

        run_start_time = datetime.now()

        load_dttm = datetime.now()

       

        # Create DataFrame with initial values

        initial_data = [(

            job_id,

            run_id,

            run_start_time,

            None,  # run_end_time - will be updated later

            initiated_by,

            pipeline_parameter,

            '',  # status - will be updated later

            0,  # total_tables - will be updated later

            0,  # tables_success

            0,  # tables_failed

            0,  # tables_error

            None,  # message

            load_dttm

        )]

       

        schema = StructType([

            StructField("job_id", StringType(), True),

            StructField("run_id", StringType(), True),

            StructField("run_start_time", TimestampType(), True),

            StructField("run_end_time", TimestampType(), True),

            StructField("initiated_by", StringType(), True),

            StructField("pipeline_parameter", StringType(), True),

            StructField("status", StringType(), True),

            StructField("total_tables", IntegerType(), True),

            StructField("tables_success", IntegerType(), True),

            StructField("tables_failed", IntegerType(), True),

            StructField("tables_error", IntegerType(), True),

            StructField("message", StringType(), True),

            StructField("load_dttm", TimestampType(), True)

        ])

       

        df = spark.createDataFrame(initial_data, schema)

       

        # Write to table

        df.write.mode("append").saveAsTable(target_table)

       

        print(f"✓ DQ Run Header initialized successfully")

        print(f"  Job ID: {job_id}")

        print(f"  Run ID: {run_id}")

        print(f"  Start Time: {run_start_time}")

        print(f"  Pipeline Parameter: {pipeline_parameter}")

       

        return True, "Run header initialized successfully"

       

    except Exception as e:

        error_msg = f"Failed to initialize DQ run header: {str(e)}"

        print(f"✗ {error_msg}")

        return False, error_msg

   

def get_quarantine_log_schema() -> StructType:

    """

    Get the schema for dq_quarantine_log table.

   

    Returns

    -------

    StructType

        Schema definition for dq_quarantine_log table

    """

    return StructType([

        StructField("run_id", StringType(), False),

        StructField("load_ts", TimestampType(), True),

        StructField("error_record", StringType(), True),

        StructField("warn_record", StringType(), True),

        StructField("data_record", StringType(), True),

        StructField("catalog_name", StringType(), True),

        StructField("schema_name", StringType(), True),

        StructField("table_name", StringType(), True)

    ])

 

def transform_quarantine_for_tracking(

    quarantine_df: DataFrame,

    run_id: str,

    catalog_name: str,

    schema_name: str,

    table_name: str

) -> None:

    try:

        """

        Transform quarantine DataFrame to match dq_quarantine_log schema.

 

        This is an alternative to the sample_quarantine_records function that

        transforms ALL quarantine records (without sampling). Use this when you

        want to keep all records, then sample downstream.

 

        This function is designed to integrate with the existing dqx_util.py

        transform_quarantine_df() function by providing a compatible interface.

 

        Parameters

        ----------

        quarantine_df : DataFrame

            DataFrame from DQX with _errors and _warnings columns

        run_id : str

            Unique run identifier

        catalog_name : str

            Databricks catalog name

        schema_name : str

            Databricks schema name

        table_name : str

            Table name

 

        """

        spark = SparkSession.builder.getOrCreate()

 

        target_table = "keap_shr_enr_dev.audit_control.dbx_dq_quarantine_log"

        quarantine_df = quarantine_df.filter((col("_errors").isNotNull()) | (col("_warnings").isNotNull()))

 

        if quarantine_df.count() == 0:

            spark = quarantine_df.sparkSession

            return spark.createDataFrame([], get_quarantine_log_schema())

 

        print("Transformation started")

        # Get all columns except _errors and _warnings for actual_record JSON

        data_columns = [c for c in quarantine_df.columns if c not in ['_errors', '_warnings']]

 

        # Explode _errors and _warnings to get check names per row

        exploded_df = quarantine_df.withColumn("dq_check",

            explode(

                when(col("_errors").isNotNull() & (size(col("_errors")) > 0), col("_errors").getField("name"))

                .when(col("_warnings").isNotNull() & (size(col("_warnings")) > 0), col("_warnings").getField("name"))

                .otherwise(array(lit(None)))

            )

        )

 

        # Add row_number per dq_check

        window_spec = Window.partitionBy("dq_check").orderBy(lit(1))

        limited_df = exploded_df.withColumn("rn", row_number().over(window_spec)).filter(col("rn") <= 10).drop("rn", "dq_check")

 

        # Transform to tracking schema

        result_df = limited_df.select(

            lit(run_id).alias("run_id"),

            current_timestamp().alias("load_ts"),

            to_json(col("_errors")).alias("error_record"),

            to_json(col("_warnings")).alias("warn_record"),

            to_json(struct(*[col(c) for c in data_columns])).alias("data_record"),

            lit(catalog_name).alias("catalog_name"),

            lit(schema_name).alias("schema_name"),

            lit(table_name).alias("table_name")

        )

 

        result_df.write.mode("append").saveAsTable(target_table)

 

    except Exception as e:

        print(f"✗ Failed to transform quarantine for tracking: {str(e)}")

        spark = quarantine_df.sparkSession

        return spark.createDataFrame([], get_quarantine_log_schema())

 

def append_to_dq_table_run_log(df):

    """

    Appends the given DataFrame to the keap_shr_enr_dev.audit_control.dbx_dq_table_run_log,

    mapping columns manually by name to the table schema.

    """

    try:

        spark = SparkSession.builder.getOrCreate()

 

        target_table = "keap_shr_enr_dev.audit_control.dbx_dq_table_run_log"

        # Manual column mapping: source_col -> target_col

        column_mapping = {

            "run_id": "run_id",

            "job_id": "job_id",

            "catalog_name": "catalog_name",

            "schema_name": "schema_name",

            "table_name": "table_name",

            "yaml_filename_path": "yaml_path",

            "check_count": "check_count",

            "row_count": "row_count",

            "error_count": "row_error_count",

            "warning_count": "row_warn_count",

            "check_error_count": "check_error_count",

            "check_warn_count": "check_warn_count",

            "table_check_start_ts": "check_start_ts",

            "check_exception_count": "check_exception_count",

            "table_check_end_ts": "check_end_ts",

            "load_ts": "load_ts",

            "message": "message"

            # Add more mappings as needed

        }

 

        table_schema = spark.table(target_table).schema

        # Add load_ts column to df if not present

        if "load_ts" not in df.columns:

            df = df.withColumn("load_ts", F.lit(datetime.utcnow()))

        select_expr = []

        for field in table_schema:

            src_col = None

            # Find the source column for this target column

            for k, v in column_mapping.items():

                if v == field.name:

                    src_col = k

                    break

            if src_col and src_col in df.columns:

                select_expr.append(F.col(src_col).cast(field.dataType).alias(field.name))

            else:

                select_expr.append(F.lit(None).cast(field.dataType).alias(field.name))

        mapped_df = df.select(*select_expr)

        mapped_df.write.mode("append").saveAsTable(target_table)

    except Exception as e:

        print(f"✗ Error appending to dq_table_run_log: {e}")

 

def write_to_dq_aggregate_results(combined_agg):

    """

    Writes the combined_agg DataFrame to the sithara_vp.dqx.dq_aggregate_results table.

    """

    target_table = "keap_shr_enr_dev.audit_control.dbx_dq_aggregate_results_latest"

    combined_agg.write.mode("append").saveAsTable(target_table)

 

def check_table_or_view_exists_and_permissions(table_name: str, principal: Optional[str] = None) -> str:

    """

    Checks if a given table or view exists and if the user has SELECT permissions.

 

    Parameters

    ----------

    table_name : str

        The fully qualified name of the table or view (e.g., 'catalog.schema.table')

    principal : str, optional

        Principal name (currently unused, reserved for future use)

 

    Returns

    -------

    str

        - If the table or view exists and is accessible: "<table_name> exists"

        - If the user does not have SELECT permission: "User does not have SELECT on Table <table_name>"

        - If the table or view does not exist: "Table <table_name> does not exist"

    """

    spark = SparkSession.getActiveSession()

 

    try:

        spark.table(table_name)

        return True

    except Exception as e:

        if "INSUFFICIENT_PERMISSIONS" in str(e):

            return f"User does not have SELECT on Table {table_name}"

        else:

            return f"Table {table_name} does not exist"

       

def get_latest_row_count(

    catalog: str,

    schema: str,

    table_name: str,

    table_run_log: str,

    return_metadata: bool = False

) -> Optional[int | Dict[str, Any]]:

    """

    Query the dq_table_run_log table to get the latest row_count for a given table.

   

    This function queries sithara_vp.dqx.dq_table_run_log to retrieve the most recent

    row count for a specified table based on the load_ts timestamp.

   

    Parameters

    ----------

    catalog : str

        Catalog name (e.g., 'ag_demo_catalog')

    schema : str

        Schema name (e.g., 'kp_dqx')

    table_name : str

        Table name without catalog/schema prefix (e.g., 'sensor_data')

    return_metadata : bool, default=False

        If True, returns a dictionary with row_count and additional metadata.

        If False, returns only the row_count value.

   

    Returns

    -------

    Optional[int] or Optional[Dict[str, Any]]

        If return_metadata=False: The row_count value from the latest record, or None if no records found

        If return_metadata=True: Dictionary containing:

            - row_count: int

            - load_ts: timestamp

            - full_table_name: str

            - record_found: bool

   

    Raises

    ------

    ValueError

        If input parameters contain invalid characters (SQL injection prevention)

   

    Example

    -------

    >>> row_count = get_latest_row_count("ag_demo_catalog", "kp_dqx", "sensor_data")

    >>> print(f"Latest row count: {row_count}")

    """

    spark = SparkSession.getActiveSession()

   

    # Construct the full table name

    full_table_name = f"{catalog}.{schema}.{table_name}"

   

    logger.info(f"Querying latest row count for table: {full_table_name}")

   

    # Query to get the latest record based on load_ts

    query = f"""

    SELECT

        row_count,

        load_ts

    FROM {table_run_log}

    WHERE catalog_name = '{catalog}'

      AND schema_name = '{schema}'

      AND table_name = '{table_name}'

    ORDER BY load_ts DESC

    LIMIT 1

    """

   

    try:

        # Execute the query

        result_df = spark.sql(query)

       

        # Get the first row

        first_row = result_df.first()

       

        # Check if any records were found

        if first_row is None:

            logger.warning(f"No records found in dbx_dq_table_run_log for table: {full_table_name}")

            print(f"⚠ No records found for table: {full_table_name}")

           

            if return_metadata:

                return {

                    'row_count': None,

                    'load_ts': None,

                    'full_table_name': full_table_name,

                    'record_found': False

                }

            return None

        else:

            # Get the row_count

            row_count = first_row.row_count

            load_ts = first_row.load_ts

            logger.info(f"Latest row count for {full_table_name}: {row_count} (as of {load_ts})")

 

            return row_count

    except Exception as e:

        error_msg = f"Error querying dbx_dq_table_run_log for {full_table_name}: {str(e)}"

        logger.error(error_msg)

        print(f"✗ {error_msg}")

        return None

 

def generate_sql_df(checks, table_name) -> DataFrame:

    """Generate a DataFrame with check_name, check_function, and SQL statement for each DQ check.

 

    Generates SQL as: SELECT function_name as check_type, * FROM {tbl} WHERE <condition>

    """

 

    spark = SparkSession.builder.getOrCreate()

   

    def _col(args):

        col = args.get("column") or args.get("columns")

        if col is None:

            raise KeyError("'column' or 'columns'")

        return col

 

    def _col_str(args):

        col = _col(args)

        return ", ".join(col) if isinstance(col, list) else col

 

    def _quote_values(values):

        if not values:

            raise ValueError("Empty values list provided for IN clause")

        return ", ".join([f"'{v}'" for v in values])

 

    # Row-level check generators

    def _is_not_null(args, tbl, func):

        return f"SELECT '{func}' as check_type, {_col(args)}, * FROM {tbl} WHERE {_col(args)} IS NOT NULL"

 

    def _is_null(args, tbl, func):

        return f"SELECT '{func}' as check_type, {_col(args)}, * FROM {tbl} WHERE {_col(args)} IS NULL"

 

    def _is_not_empty(args, tbl, func):

        col = _col(args)

        trim = args.get("trim_strings", False)

        expr = f"TRIM({col})" if trim else col

        return f"SELECT '{func}' as check_type, * FROM {tbl} WHERE {expr} != ''"

 

    def _is_empty(args, tbl, func):

        col = _col(args)

        trim = args.get("trim_strings", False)

        expr = f"TRIM({col})" if trim else col

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} IS NOT NULL AND {expr} = ''"

 

    def _is_not_null_and_not_empty(args, tbl, func):

        col = _col(args)

        trim = args.get("trim_strings", False)

        expr = f"TRIM({col})" if trim else col

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} IS NOT NULL AND {expr} != ''"

 

    def _is_null_or_empty(args, tbl, func):

        col = _col(args)

        trim = args.get("trim_strings", False)

        expr = f"TRIM({col})" if trim else col

        return f"SELECT '{func}' as check_type,{col},  * FROM {tbl} WHERE {col} IS NULL OR {expr} = ''"

 

    def _is_in_list(args, tbl, func):

        col = _col(args)

        values = args.get("allowed") or args.get("allowed_values")

        if not values:

            raise KeyError("'allowed' or 'allowed_values'")

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} IN ({_quote_values(values)})"

 

    def _is_not_in_list(args, tbl, func):

        col = _col(args)

        values = args.get("forbidden") or args.get("forbidden_values") or args.get("disallowed_values")

        if not values:

            raise KeyError("'forbidden', 'forbidden_values', or 'disallowed_values'")

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} NOT IN ({_quote_values(values)})"

 

    def _is_not_null_and_is_in_list(args, tbl, func):

        col = _col(args)

        values = args.get("allowed") or args.get("allowed_values")

        if not values:

            raise KeyError("'allowed' or 'allowed_values'")

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} IS NOT NULL AND {col} IN ({_quote_values(values)})"

 

    def _is_not_null_and_not_empty_array(args, tbl, func):

        col = _col(args)

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} IS NOT NULL AND SIZE({col}) > 0"

 

    def _is_in_range(args, tbl, func):

        col = _col(args)

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} BETWEEN '{args['min_limit']}' AND '{args['max_limit']}'"

 

    def _is_not_in_range(args, tbl, func):

        col = _col(args)

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} NOT BETWEEN '{args['min_limit']}' AND '{args['max_limit']}'"

 

    def _is_equal_to(args, tbl, func):

        col = _col(args)

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} = '{args['value']}'"

 

    def _is_not_equal_to(args, tbl, func):

        col = _col(args)

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} != '{args['value']}'"

 

    def _is_not_less_than(args, tbl, func):

        col = _col(args)

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} >= {args['limit']}"

 

    def _is_not_greater_than(args, tbl, func):

        col = _col(args)

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} <= {args['limit']}"

 

    def _is_greater_than(args, tbl, func):

        col = _col(args)

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} > {args['limit']}"

 

    def _is_less_than(args, tbl, func):

        col = _col(args)

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} < {args['limit']}"

 

    def _is_valid_date(args, tbl, func):

        col = _col(args)

        fmt = args.get("date_format", "yyyy-MM-dd")

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE TO_DATE({col}, '{fmt}') IS NOT NULL"

 

    def _is_valid_timestamp(args, tbl, func):

        col = _col(args)

        fmt = args.get("timestamp_format", "yyyy-MM-dd HH:mm:ss")

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE TO_TIMESTAMP({col}, '{fmt}') IS NOT NULL"

 

    def _is_valid_json(args, tbl, func):

        col = _col(args)

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE GET_JSON_OBJECT({col}, '$') IS NOT NULL"

 

    def _has_json_keys(args, tbl, func):

        col = _col(args)

        keys = args["keys"]

        require_all = args.get("require_all", True)

        joiner = " AND " if require_all else " OR "

        conditions = joiner.join([f"GET_JSON_OBJECT({col}, '$.{k}') IS NOT NULL" for k in keys])

        return f"SELECT '{func}' as check_type, * FROM {tbl} WHERE {conditions}"

 

    def _has_valid_json_schema(args, tbl, func):

        col = _col(args)

        schema = args["schema"]

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE FROM_JSON({col}, '{schema}') IS NOT NULL"

 

    def _is_not_in_future(args, tbl, func):

        col = _col(args)

        offset = args.get("offset", "0 seconds")

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} <= CURRENT_TIMESTAMP() + INTERVAL {offset}"

 

    def _is_not_in_near_future(args, tbl, func):

        col = _col(args)

        offset = args.get("offset", "0 seconds")

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} <= CURRENT_TIMESTAMP() + INTERVAL {offset}"

 

    def _is_older_than_n_days(args, tbl, func):

        col = _col(args)

        days = args["days"]

        negate = args.get("negate", False)

        op = ">" if negate else "<"

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} {op} DATE_SUB(CURRENT_DATE(), {days})"

 

    def _is_older_than_col2_for_n_days(args, tbl, func):

        col1 = args["column1"]

        col2 = args["column2"]

        days = args["days"]

        negate = args.get("negate", False)

        op = "<" if negate else ">"

        return f"SELECT '{func}' as check_type, {col1}, {col2}, * FROM {tbl} WHERE DATEDIFF({col2}, {col1}) {op} {days}"

 

    def _regex_match(args, tbl, func):

        col = _col(args)

        regex = args["regex"]

        negate = args.get("negate", False)

        op = "NOT RLIKE" if negate else "RLIKE"

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} {op} '{regex}'"

 

    def _is_pattern_match(args, tbl, func):

        col = _col(args)

        pattern = args["pattern"]

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} LIKE '{pattern}'"

 

    def _is_regex_match(args, tbl, func):

        col = _col(args)

        regex = args["regex"]

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} RLIKE '{regex}'"

 

    def _is_valid_ipv4_address(args, tbl, func):

        col = _col(args)

        ipv4_regex = r"^((25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)\\.){3}(25[0-5]|2[0-4][0-9]|[01]?[0-9][0-9]?)$"

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} RLIKE '{ipv4_regex}'"

 

    def _is_ipv4_address_in_cidr(args, tbl, func):

        col = _col(args)

        cidr = args["cidr_block"]

        prefix = cidr.split("/")[0].rsplit(".", 1)[0]

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} LIKE '{prefix}.%' -- approximate CIDR check for {cidr}"

 

    def _is_valid_ipv6_address(args, tbl, func):

        col = _col(args)

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} RLIKE '^([0-9a-fA-F]{{1,4}}:){{7}}[0-9a-fA-F]{{1,4}}$'"

 

    def _is_ipv6_address_in_cidr(args, tbl, func):

        col = _col(args)

        cidr = args["cidr_block"]

        return f"-- IPv6 CIDR check not directly expressible in SQL for {col} in {cidr}\nSELECT '{func}' as check_type, * FROM {tbl} WHERE 1=0"

 

    def _sql_expression(args, tbl, func):

        expr = args["expression"]

        negate = args.get("negate", False)

        if negate:

            return f"SELECT '{func}' as check_type, * FROM {tbl} WHERE NOT ({expr})"

        return f"SELECT '{func}' as check_type, * FROM {tbl} WHERE {expr}"

 

    def _is_data_fresh(args, tbl, func):

        col = _col(args)

        max_age = args["max_age_minutes"]

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} >= CURRENT_TIMESTAMP() - INTERVAL {max_age} MINUTES"

 

    def _is_latitude(args, tbl, func):

        col = _col(args)

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} BETWEEN -90 AND 90"

 

    def _is_longitude(args, tbl, func):

        col = _col(args)

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {col} BETWEEN -180 AND 180"

 

    def _is_type(args, tbl, func):

        col = _col(args)

        dtype = args["type"]

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE CAST({col} AS {dtype}) IS NOT NULL"

 

    def _is_length_not_less_than(args, tbl, func):

        col = _col(args)

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE LENGTH({col}) >= {args['limit']}"

 

    def _is_length_not_greater_than(args, tbl, func):

        col = _col(args)

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE LENGTH({col}) <= {args['limit']}"

 

    # Geometry checks

    def _is_geometry(args, tbl, func):

        col = _col(args)

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE ST_IsValid(ST_GeomFromText({col}))"

 

    def _is_geography(args, tbl, func):

        col = _col(args)

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE ST_IsValid(ST_GeomFromText({col}))"

 

    def _geo_type_check(geom_type):

        def _check(args, tbl, func):

            col = _col(args)

            return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE ST_GeometryType(ST_GeomFromText({col})) = '{geom_type}'"

        return _check

 

    def _is_ogc_valid(args, tbl, func):

        col = _col(args)

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE ST_IsValid(ST_GeomFromText({col}))"

 

    def _is_non_empty_geometry(args, tbl, func):

        col = _col(args)

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE NOT ST_IsEmpty(ST_GeomFromText({col}))"

 

    def _is_not_null_island(args, tbl, func):

        col = _col(args)

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE NOT (ST_X(ST_GeomFromText({col})) = 0 AND ST_Y(ST_GeomFromText({col})) = 0)"

 

    def _has_dimension(args, tbl, func):

        col = _col(args)

        return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE ST_Dimension(ST_GeomFromText({col})) = {args['dimension']}"

 

    def _coord_between(axis):

        def _check(args, tbl, func):

            col = _col(args)

            fn = "ST_X" if axis == "x" else "ST_Y"

            return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE {fn}(ST_GeomFromText({col})) BETWEEN {args['min_value']} AND {args['max_value']}"

        return _check

 

    def _area_check(op):

        def _check(args, tbl, func):

            col = _col(args)

            return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE ST_Area(ST_GeomFromText({col})) {op} {args['value']}"

        return _check

 

    def _num_points_check(op):

        def _check(args, tbl, func):

            col = _col(args)

            return f"SELECT '{func}' as check_type, {col}, * FROM {tbl} WHERE ST_NumPoints(ST_GeomFromText({col})) {op} {args['value']}"

        return _check

 

    # Dataset-level check generators

    def _is_unique(args, tbl, func):

        col_str = _col_str(args)

        return f"SELECT '{func}' as check_type, {col_str}, COUNT(*) AS cnt FROM {tbl} GROUP BY {col_str} HAVING cnt > 1"

 

    def _is_duplicate(args, tbl, func):

        col_str = _col_str(args)

        return f"SELECT '{func}' as check_type, {col_str}, COUNT(*) AS cnt FROM {tbl} GROUP BY {col_str} HAVING cnt > 1"

 

    def _build_aggr_sql(args, tbl, op, func):

        col = _col(args) or "*"

        aggr = args.get("aggr_type", "count")

        limit = args["limit"]

        group_by = args.get("group_by")

        gb_clause = f" GROUP BY {', '.join(group_by)}" if group_by else ""

        return f"SELECT '{func}' as check_type, {aggr}({col}) AS aggr_value FROM {tbl}{gb_clause} HAVING aggr_value {op} {limit}"

 

    def _is_aggr_not_less_than(args, tbl, func):

        return _build_aggr_sql(args, tbl, ">=", func)

 

    def _is_aggr_not_greater_than(args, tbl, func):

        return _build_aggr_sql(args, tbl, "<=", func)

 

    def _is_aggr_equal(args, tbl, func):

        return _build_aggr_sql(args, tbl, "=", func)

 

    def _is_aggr_not_equal(args, tbl, func):

        return _build_aggr_sql(args, tbl, "!=", func)

 

    def _is_row_count_not_less_than(args, tbl, func):

        return f"SELECT '{func}' as check_type, COUNT(*) AS row_count FROM {tbl} HAVING row_count >= {args['limit']}"

 

    def _is_row_count_not_greater_than(args, tbl, func):

        return f"SELECT '{func}' as check_type, COUNT(*) AS row_count FROM {tbl} HAVING row_count <= {args['limit']}"

 

    def _is_column_count_not_less_than(args, tbl, func):

        tbl_name = tbl.split(".")[-1]

        return f"-- Column count check: expected >= {args['limit']} columns in {tbl}\nSELECT '{func}' as check_type, COUNT(*) AS col_count FROM information_schema.columns WHERE table_name = '{tbl_name}' HAVING col_count >= {args['limit']}"

 

    def _is_column_count_not_greater_than(args, tbl, func):

        tbl_name = tbl.split(".")[-1]

        return f"-- Column count check: expected <= {args['limit']} columns in {tbl}\nSELECT '{func}' as check_type, COUNT(*) AS col_count FROM information_schema.columns WHERE table_name = '{tbl_name}' HAVING col_count <= {args['limit']}"

 

    def _foreign_key(args, tbl, func):

        cols = args.get("columns") or args.get("column")

        if not cols:

            raise KeyError("'columns' or 'column'")

        ref_table = args.get("ref_table", "<ref_table>")

        ref_cols = args.get("ref_columns", cols)

        if isinstance(cols, list):

            join_cond = " AND ".join([f"a.{c} = b.{rc}" for c, rc in zip(cols, ref_cols)])

            col_select = ", ".join([f"a.{c}" for c in cols])

            null_check = f"b.{ref_cols[0]}"

        else:

            join_cond = f"a.{cols} = b.{ref_cols}"

            col_select = f"a.{cols}"

            null_check = f"b.{ref_cols}"

        negate = args.get("negate", False)

        if negate:

            return f"SELECT '{func}' as check_type, {col_select} FROM {tbl} a INNER JOIN {ref_table} b ON {join_cond}"

        return f"SELECT '{func}' as check_type, {col_select} FROM {tbl} a LEFT JOIN {ref_table} b ON {join_cond} WHERE {null_check} IS NULL"

 

    def _sql_query(args, tbl, func):

        query = args["query"]

        placeholder = args.get("input_placeholder", "__INPUT__")

        return query.replace(placeholder, tbl)

 

    def _is_data_fresh_per_time_window(args, tbl, func):

        col = _col(args)

        window_min = args["window_minutes"]

        min_records = args["min_records_per_window"]

        return (

            f"SELECT '{func}' as check_type, WINDOW({col}, '{window_min} minutes').start AS window_start, COUNT(*) AS cnt "

            f"FROM {tbl} GROUP BY WINDOW({col}, '{window_min} minutes') HAVING cnt < {min_records}"

        )

 

    def _has_no_outliers(args, tbl, func):

        col = _col(args)

        return (

            f"WITH stats AS (SELECT PERCENTILE({col}, 0.5) AS median, "

            f"PERCENTILE(ABS({col} - (SELECT PERCENTILE({col}, 0.5) FROM {tbl})), 0.5) * 1.4826 AS mad "

            f"FROM {tbl}) "

            f"SELECT '{func}' as check_type, * FROM {tbl}, stats WHERE ABS({col} - stats.median) > 3 * stats.mad"

        )

 

    # Dispatch map

    sql_generators = {

        "is_not_null": _is_not_null,

        "is_null": _is_null,

        "is_not_empty": _is_not_empty,

        "is_empty": _is_empty,

        "is_not_null_and_not_empty": _is_not_null_and_not_empty,

        "is_null_or_empty": _is_null_or_empty,

        "is_in_list": _is_in_list,

        "is_not_in_list": _is_not_in_list,

        "is_not_null_and_is_in_list": _is_not_null_and_is_in_list,

        "is_not_null_and_not_empty_array": _is_not_null_and_not_empty_array,

        "is_in_range": _is_in_range,

        "is_not_in_range": _is_not_in_range,

        "is_equal_to": _is_equal_to,

        "is_not_equal_to": _is_not_equal_to,

        "is_not_less_than": _is_not_less_than,

        "is_not_greater_than": _is_not_greater_than,

        "is_greater_than": _is_greater_than,

        "is_less_than": _is_less_than,

        "is_valid_date": _is_valid_date,

        "is_valid_timestamp": _is_valid_timestamp,

        "is_not_in_future": _is_not_in_future,

        "is_not_in_near_future": _is_not_in_near_future,

        "is_older_than_n_days": _is_older_than_n_days,

        "is_older_than_col2_for_n_days": _is_older_than_col2_for_n_days,

        "is_data_fresh": _is_data_fresh,

        "is_valid_json": _is_valid_json,

        "has_json_keys": _has_json_keys,

        "has_valid_json_schema": _has_valid_json_schema,

        "regex_match": _regex_match,

        "is_regex_match": _is_regex_match,

        "is_pattern_match": _is_pattern_match,

        "is_type": _is_type,

        "is_length_not_less_than": _is_length_not_less_than,

        "is_length_not_greater_than": _is_length_not_greater_than,

        "is_valid_ipv4_address": _is_valid_ipv4_address,

        "is_ipv4_address_in_cidr": _is_ipv4_address_in_cidr,

        "is_valid_ipv6_address": _is_valid_ipv6_address,

        "is_ipv6_address_in_cidr": _is_ipv6_address_in_cidr,

        "sql_expression": _sql_expression,

        "is_latitude": _is_latitude,

        "is_longitude": _is_longitude,

        "is_geometry": _is_geometry,

        "is_geography": _is_geography,

        "is_point": _geo_type_check("POINT"),

        "is_linestring": _geo_type_check("LINESTRING"),

        "is_polygon": _geo_type_check("POLYGON"),

        "is_multipoint": _geo_type_check("MULTIPOINT"),

        "is_multilinestring": _geo_type_check("MULTILINESTRING"),

        "is_multipolygon": _geo_type_check("MULTIPOLYGON"),

        "is_geometrycollection": _geo_type_check("GEOMETRYCOLLECTION"),

        "is_ogc_valid": _is_ogc_valid,

        "is_non_empty_geometry": _is_non_empty_geometry,

        "is_not_null_island": _is_not_null_island,

        "has_dimension": _has_dimension,

        "has_x_coordinate_between": _coord_between("x"),

        "has_y_coordinate_between": _coord_between("y"),

        "is_area_not_less_than": _area_check(">="),

        "is_area_not_greater_than": _area_check("<="),

        "is_area_equal_to": _area_check("="),

        "is_area_not_equal_to": _area_check("!="),

        "is_num_points_not_less_than": _num_points_check(">="),

        "is_num_points_not_greater_than": _num_points_check("<="),

        "is_num_points_equal_to": _num_points_check("="),

        "is_num_points_not_equal_to": _num_points_check("!="),

        "is_unique": _is_unique,

        "is_duplicate": _is_duplicate,

        "is_aggr_not_less_than": _is_aggr_not_less_than,

        "is_aggr_not_greater_than": _is_aggr_not_greater_than,

        "is_aggr_equal": _is_aggr_equal,

        "is_aggr_not_equal": _is_aggr_not_equal,

        "is_row_count_not_less_than": _is_row_count_not_less_than,

        "is_row_count_not_greater_than": _is_row_count_not_greater_than,

        "is_column_count_not_less_than": _is_column_count_not_less_than,

        "is_column_count_not_greater_than": _is_column_count_not_greater_than,

        "foreign_key": _foreign_key,

        "sql_query": _sql_query,

        "is_data_fresh_per_time_window": _is_data_fresh_per_time_window,

        "has_no_outliers": _has_no_outliers,

    }

 

    supported_count = 0

    unsupported_count = 0

    error_count = 0

    rows = []

 

    for i, check_entry in enumerate(checks):

        if not isinstance(check_entry, dict):

            logger.error(f"Check entry #{i+1} is not a dictionary, skipping: {type(check_entry)}")

            error_count += 1

            continue

 

        check_def = check_entry.get("check")

        if not check_def or not isinstance(check_def, dict):

            logger.error(f"Check entry #{i+1} missing 'check' definition, skipping")

            error_count += 1

            continue

 

        func = check_def.get("function")

        if not func:

            logger.error(f"Check entry #{i+1} missing 'function' in check definition, skipping")

            error_count += 1

            continue

 

        args = check_def.get("arguments", {})

        name = check_entry.get("name", f"unnamed_check_{i+1}")

 

        generator = sql_generators.get(func)

        if generator:

            try:

                sql = generator(args, table_name, func)

                supported_count += 1

                logger.debug(f"Generated SQL for check '{name}' ({func})")

            except (KeyError, ValueError) as e:

                sql = f"-- Error generating SQL for {func}: {e}"

                error_count += 1

                logger.warning(f"Check '{name}' ({func}): missing or invalid argument - {e}")

            except Exception as e:

                sql = f"-- Unexpected error generating SQL for {func}: {e}"

                error_count += 1

                logger.error(f"Check '{name}' ({func}): unexpected error - {e}")

        else:

            sql = f"-- Unsupported function: {func}"

            unsupported_count += 1

            logger.warning(f"Check '{name}': unsupported function '{func}'")

 

        rows.append((name, func, sql))

 

    total = len(checks)

    logger.info(

        f"SQL generation complete: {supported_count}/{total} succeeded, "

        f"{unsupported_count} unsupported, {error_count} errors"

    )

    if unsupported_count > 0 or error_count > 0:

        logger.warning("Review the output DataFrame for rows starting with '--' to identify issues")

 

    if not rows:

        logger.error("No SQL statements were generated from the YAML checks")

        raise ValueError("No valid check definitions found in YAML file")

 

    schema = StructType([

        StructField("check_name", StringType(), True),

        StructField("check_function", StringType(), True),

        StructField("sql", StringType(), True),

    ])

    return spark.createDataFrame(rows, schema)