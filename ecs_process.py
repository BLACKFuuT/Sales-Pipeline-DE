import boto3
import awswrangler as wr
import pandas as pd
import numpy as np
import io
import os
import sys

# ─── Config (injected as ECS env vars) ────────────────────
BUCKET      = os.environ.get('BUCKET_NAME',   'my-pipeline-bucket-2026')
GLUE_DB     = os.environ.get('GLUE_DATABASE', 'sales_pipeline_db')
GLUE_TABLE  = os.environ.get('GLUE_TABLE',    'processed_sales_cleaned_parquet')
OUTPUT_PATH = os.environ.get('OUTPUT_PATH',   'analytics/')
REGION      = os.environ.get('AWS_REGION',    'ap-south-1')

print("=" * 55)
print("  ECS Processing Job Started")
print(f"  Glue DB    : {GLUE_DB}")
print(f"  Glue Table : {GLUE_TABLE}")
print(f"  Bucket     : {BUCKET}")
print(f"  Region     : {REGION}")
print("=" * 55)

# ─── Set default boto3 session for awswrangler ─────────────
session = boto3.Session(region_name=REGION)
boto3.setup_default_session(region_name=REGION)

# ─── Get S3 location of a table from Glue Catalog ─────────
glue = boto3.client('glue', region_name=REGION)

def get_table_location(database, table):
    resp     = glue.get_table(DatabaseName=database, Name=table)
    location = resp['Table']['StorageDescriptor']['Location']
    print(f"[CATALOG] {database}.{table} --> {location}")
    return location

# ─── READ from Glue Catalog ────────────────────────────────
try:
    print(f"\n[READ] Reading parquet from Glue Catalog: {GLUE_DB}.{GLUE_TABLE}")
    parquet_location = get_table_location(GLUE_DB, GLUE_TABLE)

    # If location points to a single file, read it directly (no dataset=True)
    # If it points to a folder, use dataset=True
    is_folder = parquet_location.endswith('/')

    df = wr.s3.read_parquet(
        path          = parquet_location,
        dataset       = is_folder,
        boto3_session = session
    )
    print(f"[READ] Parquet success — shape: {df.shape}")

except Exception as e:
    print(f"[READ] Parquet failed: {e}")
    print("[READ] Falling back to CSV table...")
    try:
        csv_location = get_table_location(GLUE_DB, 'processed_sales_cleaned_csv')
        print(f"[READ] CSV location: {csv_location}")

        is_folder = csv_location.endswith('/')

        df = wr.s3.read_csv(
            path          = csv_location,
            dataset       = is_folder,
            boto3_session = session
        )
        print(f"[READ] CSV success — shape: {df.shape}")

    except Exception as e2:
        print(f"[READ] Both reads failed: {e2}")
        raise

print(f"[READ] Columns : {list(df.columns)}")
print(f"[READ] Sample  :\n{df.head(3)}\n")

# ─── Ensure correct types ──────────────────────────────────
df['price']      = pd.to_numeric(df['price'],    errors='coerce').round(2)
df['quantity']   = pd.to_numeric(df['quantity'], errors='coerce').astype('Int64')
df['revenue']    = pd.to_numeric(df['revenue'],  errors='coerce').round(2)
df['order_date'] = pd.to_datetime(df['order_date'], errors='coerce')
df['month']      = df['order_date'].dt.month
df['year']       = df['order_date'].dt.year
df['quarter']    = df['order_date'].dt.quarter
df.dropna(subset=['price', 'quantity', 'revenue', 'order_date'], inplace=True)

print(f"[PREP] Clean shape: {df.shape}")


# ══════════════════════════════════════════════════════════
#  AGGREGATION 1 — Revenue per product
# ══════════════════════════════════════════════════════════
product_revenue = df.groupby('product').agg(
    total_revenue   =('revenue',  'sum'),
    total_orders    =('order_id', 'count'),
    avg_order_value =('revenue',  'mean'),
    total_units     =('quantity', 'sum'),
    max_order       =('revenue',  'max'),
    min_order       =('revenue',  'min'),
).reset_index()

total_rev = np.sum(product_revenue['total_revenue'].values)
product_revenue['revenue_share_pct'] = np.round(
    (product_revenue['total_revenue'].values / total_rev) * 100, 2
)
product_revenue['revenue_rank']    = product_revenue['total_revenue'] \
    .rank(ascending=False).astype(int)
product_revenue['avg_order_value'] = product_revenue['avg_order_value'].round(2)
product_revenue['total_revenue']   = product_revenue['total_revenue'].round(2)
product_revenue = product_revenue.sort_values('revenue_rank')

print("\n[AGG 1] Product Revenue:")
print(product_revenue[['product', 'total_revenue', 'revenue_share_pct',
                        'revenue_rank']].to_string(index=False))


# ══════════════════════════════════════════════════════════
#  AGGREGATION 2 — Monthly revenue
# ══════════════════════════════════════════════════════════
monthly_revenue = df.groupby(['year', 'month']).agg(
    monthly_revenue  =('revenue',     'sum'),
    monthly_orders   =('order_id',    'count'),
    monthly_units    =('quantity',    'sum'),
    unique_customers =('customer_id', 'nunique'),
).reset_index()

monthly_revenue['month_label']     = monthly_revenue.apply(
    lambda r: f"{int(r['year'])}-{int(r['month']):02d}", axis=1
)
monthly_revenue['monthly_revenue'] = monthly_revenue['monthly_revenue'].round(2)
monthly_revenue['avg_order_value'] = (
    monthly_revenue['monthly_revenue'] / monthly_revenue['monthly_orders']
).round(2)

# Daily revenue + 7-day rolling average using NumPy
daily = df.groupby('order_date')['revenue'].sum().reset_index().sort_values('order_date')
daily['rolling_7d_avg'] = np.round(
    pd.Series(daily['revenue'].values)
      .rolling(window=7, min_periods=1).mean().values, 2
)
daily['order_date'] = daily['order_date'].dt.strftime('%Y-%m-%d')

print("\n[AGG 2] Monthly Revenue (first 4):")
print(monthly_revenue[['month_label', 'monthly_revenue',
                        'monthly_orders', 'unique_customers']].head(4).to_string(index=False))


# ══════════════════════════════════════════════════════════
#  AGGREGATION 3 — Customer metrics + segmentation
# ══════════════════════════════════════════════════════════
customer_metrics = df.groupby('customer_id').agg(
    total_spent     =('revenue',    'sum'),
    total_orders    =('order_id',   'count'),
    avg_order_value =('revenue',    'mean'),
    total_units     =('quantity',   'sum'),
    first_order     =('order_date', 'min'),
    last_order      =('order_date', 'max'),
    unique_products =('product',    'nunique'),
).reset_index()

customer_metrics['total_spent']     = customer_metrics['total_spent'].round(2)
customer_metrics['avg_order_value'] = customer_metrics['avg_order_value'].round(2)
customer_metrics['first_order']     = customer_metrics['first_order'].dt.strftime('%Y-%m-%d')
customer_metrics['last_order']      = customer_metrics['last_order'].dt.strftime('%Y-%m-%d')

spend = customer_metrics['total_spent'].values
p33, p66 = np.percentile(spend, 33), np.percentile(spend, 66)
customer_metrics['segment'] = np.where(
    spend >= p66, 'High Value',
    np.where(spend >= p33, 'Mid Value', 'Low Value')
)

print("\n[AGG 3] Customer Segments:")
print(customer_metrics.groupby('segment')['customer_id']
      .count().reset_index().rename(columns={'customer_id': 'count'}).to_string(index=False))


# ══════════════════════════════════════════════════════════
#  AGGREGATION 4 — Quarterly summary
# ══════════════════════════════════════════════════════════
quarterly = df.groupby(['year', 'quarter']).agg(
    quarterly_revenue =('revenue',     'sum'),
    quarterly_orders  =('order_id',    'count'),
    unique_customers  =('customer_id', 'nunique'),
    top_product       =('product',     lambda x: x.value_counts().index[0]),
).reset_index()
quarterly['quarterly_revenue'] = quarterly['quarterly_revenue'].round(2)
quarterly['quarter_label']     = quarterly.apply(
    lambda r: f"{int(r['year'])}-Q{int(r['quarter'])}", axis=1
)

print("\n[AGG 4] Quarterly Summary:")
print(quarterly[['quarter_label', 'quarterly_revenue',
                  'quarterly_orders', 'top_product']].to_string(index=False))


# ══════════════════════════════════════════════════════════
#  NumPy statistical summary
# ══════════════════════════════════════════════════════════
rev = df['revenue'].values
print("\n[STATS] NumPy Revenue Statistics:")
print(f"  Total   : ${np.sum(rev):>12,.2f}")
print(f"  Mean    : ${np.mean(rev):>12,.2f}")
print(f"  Median  : ${np.median(rev):>12,.2f}")
print(f"  Std Dev : ${np.std(rev):>12,.2f}")
print(f"  P25     : ${np.percentile(rev, 25):>12,.2f}")
print(f"  P75     : ${np.percentile(rev, 75):>12,.2f}")
print(f"  Max     : ${np.max(rev):>12,.2f}")


# ══════════════════════════════════════════════════════════
#  Save outputs to S3 + register in Glue Catalog
# ══════════════════════════════════════════════════════════

def save_to_catalog(dataframe, s3_path, table_name, description):
    """Write parquet to S3 and register/update table in Glue Catalog."""
    try:
        wr.s3.to_parquet(
            df            = dataframe,
            path          = s3_path,
            dataset       = True,
            database      = GLUE_DB,
            table         = table_name,
            mode          = 'overwrite',
            boto3_session = session
        )
        print(f"[SAVE] {description} --> {s3_path}  (Glue table: {table_name})")
    except Exception as e:
        print(f"[SAVE ERROR] {description}: {e}")
        raise

def save_csv_backup(dataframe, key, description):
    """Save a CSV copy for easy Athena querying."""
    try:
        s3c = boto3.client('s3', region_name=REGION)
        buf = io.StringIO()
        dataframe.to_csv(buf, index=False)
        s3c.put_object(
            Bucket      = BUCKET,
            Key         = key,
            Body        = buf.getvalue().encode('utf-8'),
            ContentType = 'text/csv'
        )
        print(f"[CSV]  {description} --> s3://{BUCKET}/{key}")
    except Exception as e:
        print(f"[CSV ERROR] {description}: {e}")

print("\n[UPLOAD] Writing outputs to S3 and Glue Catalog...")

save_to_catalog(
    product_revenue,
    f"s3://{BUCKET}/analytics/product_revenue/",
    "analytics_product_revenue",
    "Product revenue"
)
save_to_catalog(
    monthly_revenue,
    f"s3://{BUCKET}/analytics/monthly/",
    "analytics_monthly_revenue",
    "Monthly revenue"
)
save_to_catalog(
    customer_metrics,
    f"s3://{BUCKET}/analytics/customers/",
    "analytics_customer_metrics",
    "Customer metrics"
)
save_to_catalog(
    quarterly,
    f"s3://{BUCKET}/analytics/quarterly/",
    "analytics_quarterly_summary",
    "Quarterly summary"
)
save_to_catalog(
    daily,
    f"s3://{BUCKET}/analytics/daily/",
    "analytics_daily_revenue",
    "Daily revenue"
)

# CSV backups
save_csv_backup(product_revenue,  'analytics/product_revenue/product_revenue.csv',  'Product revenue CSV')
save_csv_backup(monthly_revenue,  'analytics/monthly/monthly_revenue.csv',           'Monthly revenue CSV')
save_csv_backup(customer_metrics, 'analytics/customers/customer_metrics.csv',        'Customer metrics CSV')

# ─── Verify S3 outputs ─────────────────────────────────────
s3c  = boto3.client('s3', region_name=REGION)
resp = s3c.list_objects_v2(Bucket=BUCKET, Prefix='analytics/')
print(f"\n[VERIFY] Files in S3 /analytics/: {resp.get('KeyCount', 0)}")
for obj in resp.get('Contents', []):
    print(f"  {obj['Key']:65s} ({obj['Size']/1024:.1f} KB)")

# ─── Verify Glue Catalog tables ────────────────────────────
tables = glue.get_tables(DatabaseName=GLUE_DB)
print(f"\n[CATALOG] All tables in {GLUE_DB}:")
for t in tables['TableList']:
    print(f"  {t['Name']:45s} {t['StorageDescriptor']['Location']}")

print("\n" + "=" * 55)
print("  ECS Processing Job Complete!")
print("=" * 55)

sys.exit(0)