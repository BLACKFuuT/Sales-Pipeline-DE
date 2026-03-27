import boto3
import pandas as pd
import psycopg2
import io
import os
import json

# ─── Config ────────────────────────────────────────────────
BUCKET   = os.environ['BUCKET_NAME']
DB_HOST  = os.environ['RDS_HOST']
DB_NAME  = os.environ['DB_NAME']
DB_USER  = os.environ['DB_USER']
DB_PASS  = os.environ['DB_PASS']
GLUE_DB  = os.environ.get('GLUE_DATABASE', 'sales_pipeline_db')
REGION   = os.environ.get('AWS_REGION',    'ap-south-1')

# ─── Glue → PostgreSQL type mapping ───────────────────────
GLUE_TO_PG = {
    'string':    'VARCHAR(100)',
    'double':    'DECIMAL(12,2)',
    'float':     'DECIMAL(12,2)',
    'int':       'INT',
    'bigint':    'BIGINT',
    'boolean':   'BOOLEAN',
    'timestamp': 'TIMESTAMP',
    'date':      'DATE',
    'long':      'BIGINT',
}

def get_glue_schema(glue_client, database, table):
    """Fetch column names and types from Glue Catalog."""
    resp    = glue_client.get_table(DatabaseName=database, Name=table)
    columns = resp['Table']['StorageDescriptor']['Columns']
    print(f"[GLUE] Schema for {database}.{table}:")
    for col in columns:
        print(f"  {col['Name']:30s} {col['Type']}")
    return columns

def glue_cols_to_pg_ddl(columns, primary_key=None):
    """Convert Glue columns to PostgreSQL column definitions."""
    col_defs = []
    for col in columns:
        pg_type = GLUE_TO_PG.get(col['Type'].lower(), 'VARCHAR(200)')
        if primary_key and col['Name'] == primary_key:
            col_defs.append(f"    {col['Name']:30s} {pg_type} PRIMARY KEY")
        else:
            col_defs.append(f"    {col['Name']:30s} {pg_type}")
    return ',\n'.join(col_defs)

def get_s3_location(glue_client, database, table):
    """Get S3 location of a Glue table."""
    resp     = glue_client.get_table(DatabaseName=database, Name=table)
    location = resp['Table']['StorageDescriptor']['Location']
    print(f"[GLUE] S3 location for {table}: {location}")
    return location

def lambda_handler(event, context):
    print("=" * 55)
    print("  load-rds-lambda started")
    print(f"  Glue DB : {GLUE_DB}")
    print(f"  RDS Host: {DB_HOST}")
    print("=" * 55)

    glue = boto3.client('glue', region_name=REGION)
    s3   = boto3.client('s3',   region_name=REGION)

    # ══════════════════════════════════════════════════════
    #  STEP 1 — Read schema from Glue Catalog
    # ══════════════════════════════════════════════════════
    print("\n[SCHEMA] Reading schemas from Glue Catalog...")

    # Get schema for orders table from processed_sales_cleaned
    orders_cols   = get_glue_schema(glue, GLUE_DB, 'processed_sales_cleaned_csv')

    # Get schema for customers table from analytics_customer_metrics
    customer_cols = get_glue_schema(glue, GLUE_DB, 'analytics_customer_metrics')

    # ══════════════════════════════════════════════════════
    #  STEP 2 — Read data from S3 (location from Glue)
    # ══════════════════════════════════════════════════════
    print("\n[READ] Reading data from S3 via Glue locations...")

    # Read orders data
    orders_location = get_s3_location(glue, GLUE_DB, 'processed_sales_cleaned_csv')
    obj = s3.get_object(Bucket=BUCKET, Key='processed/sales_cleaned.csv')
    df  = pd.read_csv(io.BytesIO(obj['Body'].read()))
    print(f"[READ] Orders data shape: {df.shape}")
    print(f"[READ] Columns: {list(df.columns)}")

    # Read customer metrics data
    cust_location = get_s3_location(glue, GLUE_DB, 'analytics_customer_metrics')
    cust_obj = s3.get_object(Bucket=BUCKET, Key='analytics/customers/customer_metrics.csv')
    cust_df  = pd.read_csv(io.BytesIO(cust_obj['Body'].read()))
    print(f"[READ] Customer data shape: {cust_df.shape}")

    # ══════════════════════════════════════════════════════
    #  STEP 3 — Connect to RDS
    # ══════════════════════════════════════════════════════
    conn = psycopg2.connect(
        host=DB_HOST, dbname=DB_NAME,
        user=DB_USER, password=DB_PASS,
        port=5432, connect_timeout=10
    )
    cur = conn.cursor()
    print("\n[DB] Connected to RDS PostgreSQL")

    # ══════════════════════════════════════════════════════
    #  STEP 4 — Auto-create tables using Glue schema
    # ══════════════════════════════════════════════════════
    print("\n[SCHEMA] Creating RDS tables from Glue schema...")

    # Drop existing tables
    cur.execute("DROP TABLE IF EXISTS orders;")
    cur.execute("DROP TABLE IF EXISTS customers;")
    conn.commit()

    # Build customers DDL from Glue schema
    customer_ddl = glue_cols_to_pg_ddl(customer_cols, primary_key='customer_id')
    create_customers_sql = f"""
        CREATE TABLE customers (
{customer_ddl}
        );
    """
    print(f"\n[DDL] customers:\n{create_customers_sql}")
    cur.execute(create_customers_sql)
    conn.commit()
    print("[OK] customers table created from Glue schema")

    # Build orders DDL from Glue schema
    orders_ddl = glue_cols_to_pg_ddl(orders_cols, primary_key='order_id')
    create_orders_sql = f"""
        CREATE TABLE orders (
{orders_ddl}
        );
    """
    print(f"\n[DDL] orders:\n{create_orders_sql}")
    cur.execute(create_orders_sql)
    conn.commit()
    print("[OK] orders table created from Glue schema")

    # Add indexes
    cur.execute("CREATE INDEX idx_orders_customer ON orders(customer_id);")
    cur.execute("CREATE INDEX idx_orders_date     ON orders(order_date);")
    cur.execute("CREATE INDEX idx_orders_product  ON orders(product);")
    conn.commit()
    print("[OK] Indexes created")

    # ══════════════════════════════════════════════════════
    #  STEP 5 — Insert customers first (FK reference)
    # ══════════════════════════════════════════════════════
    print("\n[INSERT] Loading customers...")

    # Get actual columns from Glue schema
    cust_col_names = [c['Name'] for c in customer_cols]
    placeholders   = ', '.join(['%s'] * len(cust_col_names))
    col_list       = ', '.join(cust_col_names)

    cust_inserted = 0
    for _, row in cust_df.iterrows():
        values = []
        for col in cust_col_names:
            val = row.get(col, None)
            # Convert numpy types to native Python
            if pd.isna(val) if not isinstance(val, str) else False:
                values.append(None)
            else:
                values.append(val)
        try:
            cur.execute(f"""
                INSERT INTO customers ({col_list})
                VALUES ({placeholders})
                ON CONFLICT (customer_id) DO UPDATE
                  SET total_orders = EXCLUDED.total_orders,
                      total_spent  = EXCLUDED.total_spent
            """, values)
            cust_inserted += 1
        except Exception as e:
            print(f"[SKIP] customer {row.get('customer_id')}: {e}")
            conn.rollback()

    conn.commit()
    print(f"[INSERT] Customers upserted: {cust_inserted}")

    # ══════════════════════════════════════════════════════
    #  STEP 6 — Insert orders
    # ══════════════════════════════════════════════════════
    print("\n[INSERT] Loading orders...")

    # Only insert columns that exist in both the Glue schema and the DataFrame
    orders_col_names = [c['Name'] for c in orders_cols if c['Name'] in df.columns]
    placeholders     = ', '.join(['%s'] * len(orders_col_names))
    col_list         = ', '.join(orders_col_names)

    # Parse order_date
    df['order_date'] = pd.to_datetime(df['order_date'], errors='coerce')

    ord_inserted = 0
    ord_skipped  = 0
    for _, row in df.iterrows():
        values = []
        for col in orders_col_names:
            val = row.get(col, None)
            if col == 'order_date' and pd.notna(val):
                values.append(val.date() if hasattr(val, 'date') else val)
            elif pd.isna(val) if not isinstance(val, str) else False:
                values.append(None)
            else:
                values.append(val)
        try:
            cur.execute(f"""
                INSERT INTO orders ({col_list})
                VALUES ({placeholders})
                ON CONFLICT (order_id) DO NOTHING
            """, values)
            ord_inserted += 1
        except Exception as e:
            print(f"[SKIP] order {row.get('order_id')}: {e}")
            conn.rollback()
            ord_skipped += 1

    conn.commit()
    print(f"[INSERT] Orders inserted : {ord_inserted}")
    print(f"[INSERT] Orders skipped  : {ord_skipped}")

    # ══════════════════════════════════════════════════════
    #  STEP 7 — Verify with SQL queries
    # ══════════════════════════════════════════════════════
    print("\n[VERIFY] Running verification queries...")

    cur.execute("SELECT COUNT(*) FROM customers;")
    cust_count = cur.fetchone()[0]

    cur.execute("SELECT COUNT(*) FROM orders;")
    ord_count = cur.fetchone()[0]

    cur.execute("""
        SELECT product,
               COUNT(*)                        AS orders,
               ROUND(SUM(revenue)::numeric, 2) AS revenue
        FROM orders
        GROUP BY product
        ORDER BY revenue DESC
        LIMIT 5;
    """)
    print(f"\n[QUERY] Top 5 products by revenue:")
    for row in cur.fetchall():
        print(f"  {row[0]:15s}  orders: {row[1]:4d}  revenue: ${float(row[2]):,.2f}")

    cur.execute("""
        SELECT customer_id, total_orders, total_spent
        FROM customers
        ORDER BY total_spent DESC
        LIMIT 3;
    """)
    print(f"\n[QUERY] Top 3 customers by spend:")
    for row in cur.fetchall():
        print(f"  {row[0]:12s}  orders: {row[1]}  spent: ${float(row[2]):,.2f}")

    cur.close()
    conn.close()

    result = {
        'statusCode':         200,
        'message':            'RDS load complete — schema from Glue Catalog',
        'customers_upserted': cust_inserted,
        'orders_inserted':    ord_inserted,
        'orders_skipped':     ord_skipped,
        'total_customers':    cust_count,
        'total_orders':       ord_count
    }
    print(f"\n[DONE] {json.dumps(result, indent=2)}")
    return result
