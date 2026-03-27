import boto3
import json
import os
import time

# ─── Config ────────────────────────────────────────────────
WORKGROUP = os.environ['REDSHIFT_WORKGROUP']
DATABASE  = os.environ['REDSHIFT_DB']
IAM_ROLE  = os.environ['REDSHIFT_IAM_ROLE']
BUCKET    = os.environ['BUCKET_NAME']
GLUE_DB   = os.environ.get('GLUE_DATABASE', 'sales_pipeline_db')
REGION    = os.environ.get('AWS_REGION',    'ap-south-1')

client = boto3.client('redshift-data', region_name=REGION)
glue   = boto3.client('glue',          region_name=REGION)

# ─── Glue → Redshift type mapping ─────────────────────────
GLUE_TO_RS = {
    'string':    'VARCHAR(200)',
    'double':    'DECIMAL(12,2)',
    'float':     'DECIMAL(12,2)',
    'int':       'INT',
    'bigint':    'BIGINT',
    'boolean':   'BOOLEAN',
    'timestamp': 'TIMESTAMP',
    'date':      'DATE',
    'long':      'BIGINT',
}

# ══════════════════════════════════════════════════════════
#  Helpers
# ══════════════════════════════════════════════════════════

def get_glue_schema(database, table):
    """Fetch column names and types from Glue Catalog."""
    resp    = glue.get_table(DatabaseName=database, Name=table)
    columns = resp['Table']['StorageDescriptor']['Columns']
    print(f"[GLUE] Schema for {database}.{table}:")
    for col in columns:
        print(f"  {col['Name']:30s} {col['Type']}")
    return columns

def get_s3_location(database, table):
    """Get S3 location of a Glue table."""
    resp     = glue.get_table(DatabaseName=database, Name=table)
    location = resp['Table']['StorageDescriptor']['Location']
    print(f"[GLUE] Location for {table}: {location}")
    return location

def glue_cols_to_rs_ddl(columns):
    """Convert Glue columns to Redshift column definitions."""
    col_defs = []
    for col in columns:
        rs_type = GLUE_TO_RS.get(col['Type'].lower(), 'VARCHAR(200)')
        col_defs.append(f"    {col['Name']:30s} {rs_type}")
    return ',\n'.join(col_defs)

def run_sql(sql, description):
    """Execute SQL on Redshift Serverless and wait for completion."""
    resp     = client.execute_statement(
        WorkgroupName=WORKGROUP,
        Database=DATABASE,
        Sql=sql
    )
    query_id = resp['Id']
    print(f"[SQL] {description} — id: {query_id}")

    while True:
        result = client.describe_statement(Id=query_id)
        status = result['Status']
        if status == 'FINISHED':
            print(f"[OK]  {description}")
            return query_id
        elif status == 'FAILED':
            raise Exception(f"Query failed [{description}]: {result['Error']}")
        time.sleep(3)

def get_count(query_id):
    result = client.get_statement_result(Id=query_id)
    return result['Records'][0][0]['longValue']

def copy_from_s3(table, s3_path, col_names):
    """Run COPY command for a table."""
    col_list = ', '.join(col_names)
    run_sql(f"""
        COPY {table} ({col_list})
        FROM '{s3_path}'
        IAM_ROLE '{IAM_ROLE}'
        FORMAT AS CSV
        IGNOREHEADER 1
        IGNOREBLANKLINES
        ACCEPTINVCHARS
        TRUNCATECOLUMNS
        REGION '{REGION}';
    """, f"COPY {table}")

# ══════════════════════════════════════════════════════════
#  Lambda handler
# ══════════════════════════════════════════════════════════

def lambda_handler(event, context):
    print("=" * 55)
    print("  load-redshift-lambda started")
    print(f"  Workgroup : {WORKGROUP}")
    print(f"  Glue DB   : {GLUE_DB}")
    print(f"  Bucket    : {BUCKET}")
    print("=" * 55)

    # ══════════════════════════════════════════════════════
    #  STEP 1 — Read schemas from Glue Catalog
    # ══════════════════════════════════════════════════════
    print("\n[SCHEMA] Reading schemas from Glue Catalog...")

    fact_cols     = get_glue_schema(GLUE_DB, 'processed_sales_cleaned_csv')
    customer_cols = get_glue_schema(GLUE_DB, 'analytics_customer_metrics')
    product_cols  = get_glue_schema(GLUE_DB, 'analytics_product_revenue')

    # ══════════════════════════════════════════════════════
    #  STEP 2 — Drop and recreate tables using Glue schema
    # ══════════════════════════════════════════════════════
    print("\n[SCHEMA] Creating Redshift tables from Glue schema...")

    run_sql("DROP TABLE IF EXISTS fact_sales;",   "Drop fact_sales")
    run_sql("DROP TABLE IF EXISTS dim_customer;", "Drop dim_customer")
    run_sql("DROP TABLE IF EXISTS dim_product;",  "Drop dim_product")

    # fact_sales — from processed_sales_cleaned schema
    fact_ddl = glue_cols_to_rs_ddl(fact_cols)
    run_sql(f"""
        CREATE TABLE fact_sales (
{fact_ddl}
        )
        DISTSTYLE KEY
        DISTKEY (product)
        SORTKEY (order_date);
    """, "Create fact_sales")

    # dim_customer — from analytics_customer_metrics schema
    customer_ddl = glue_cols_to_rs_ddl(customer_cols)
    run_sql(f"""
        CREATE TABLE dim_customer (
{customer_ddl}
        )
        DISTSTYLE ALL
        SORTKEY (customer_id);
    """, "Create dim_customer")

    # dim_product — from analytics_product_revenue schema
    product_ddl = glue_cols_to_rs_ddl(product_cols)
    run_sql(f"""
        CREATE TABLE dim_product (
{product_ddl}
        )
        DISTSTYLE ALL
        SORTKEY (product);
    """, "Create dim_product")

    print("[SCHEMA] All tables created from Glue schema.")

    # ══════════════════════════════════════════════════════
    #  STEP 3 — COPY data from S3 using Glue column order
    # ══════════════════════════════════════════════════════
    print("\n[LOAD] Copying data from S3...")

    # Use exact column names from Glue schema for COPY
    fact_col_names     = [c['Name'] for c in fact_cols]
    customer_col_names = [c['Name'] for c in customer_cols]
    product_col_names  = [c['Name'] for c in product_cols]

    copy_from_s3(
        'fact_sales',
        f's3://{BUCKET}/processed/sales_cleaned.csv',
        fact_col_names
    )
    copy_from_s3(
        'dim_customer',
        f's3://{BUCKET}/analytics/customers/customer_metrics.csv',
        customer_col_names
    )
    copy_from_s3(
        'dim_product',
        f's3://{BUCKET}/analytics/product_revenue/product_revenue.csv',
        product_col_names
    )

    print("[LOAD] All tables loaded successfully.")

    # ══════════════════════════════════════════════════════
    #  STEP 4 — Verify row counts
    # ══════════════════════════════════════════════════════
    print("\n[VERIFY] Checking row counts...")

    counts = {}
    for table in ['fact_sales', 'dim_customer', 'dim_product']:
        qid           = run_sql(f"SELECT COUNT(*) FROM {table};", f"Count {table}")
        counts[table] = get_count(qid)
        print(f"[VERIFY] {table:20s} : {counts[table]:,} rows")

    # ══════════════════════════════════════════════════════
    #  STEP 5 — Return result
    # ══════════════════════════════════════════════════════
    result = {
        'statusCode': 200,
        'message':    'Redshift schema + load complete — schema from Glue Catalog',
        'row_counts': counts
    }
    print(f"\n[DONE] {json.dumps(result, indent=2)}")
    return result
