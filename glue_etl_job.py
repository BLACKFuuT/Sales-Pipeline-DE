import sys
import boto3
import pandas as pd
import numpy as np
import io
from datetime import datetime

# ─── AWS Glue imports ──────────────────────────────────────
from awsglue.utils import getResolvedOptions
from awsglue.context import GlueContext
from awsglue.job import Job
from pyspark.context import SparkContext

# ─── Init Glue context ─────────────────────────────────────
args         = getResolvedOptions(sys.argv, ['JOB_NAME'])
sc           = SparkContext()
glueContext  = GlueContext(sc)
spark        = glueContext.spark_session
job          = Job(glueContext)
job.init(args['JOB_NAME'], args)

# ─── Config ────────────────────────────────────────────────
BUCKET       = "my-pipeline-bucket-2026"
RAW_PATH     = f"s3://{BUCKET}/raw/sales_data.csv"
OUTPUT_PATH  = f"s3://{BUCKET}/processed/"

print("=" * 50)
print("Glue ETL Job started")
print(f"Input : {RAW_PATH}")
print(f"Output: {OUTPUT_PATH}")
print("=" * 50)

# ─── Step 1: Read raw CSV from S3 into Pandas ──────────────
s3      = boto3.client('s3', region_name='ap-south-1')
obj     = s3.get_object(Bucket=BUCKET, Key='raw/sales_data.csv')
df      = pd.read_csv(io.BytesIO(obj['Body'].read()))

print(f"\n[READ] Raw shape     : {df.shape}")
print(f"[READ] Null counts   :\n{df.isnull().sum()}")
print(f"[READ] Dtypes        :\n{df.dtypes}")
print(f"\nSample (raw):\n{df.head(3)}")

# ─── Step 2: Handle null values ────────────────────────────
# Fill missing price with median price of that product
df['price'] = df.groupby('product')['price'].transform(
    lambda x: x.fillna(x.median())
)

# Fill missing quantity with 1 (minimum order)
df['quantity'] = df['quantity'].fillna(1)

# Drop any remaining nulls (safety net)
df.dropna(inplace=True)

print(f"\n[CLEAN] After null handling shape: {df.shape}")
print(f"[CLEAN] Nulls remaining          : {df.isnull().sum().sum()}")

# ─── Step 3: Convert data types ────────────────────────────
df['price']      = df['price'].astype(float).round(2)
df['quantity']   = df['quantity'].astype(int)
df['order_date'] = pd.to_datetime(df['order_date'], format='%Y-%m-%d')
df['order_id']   = df['order_id'].astype(str).str.strip()
df['product']    = df['product'].astype(str).str.strip().str.title()
df['customer_id']= df['customer_id'].astype(str).str.strip()

print(f"\n[TYPES] Converted dtypes:\n{df.dtypes}")

# ─── Step 4: Create derived columns ────────────────────────
# Revenue = price × quantity  (MANDATORY derived column)
df['revenue'] = (df['price'] * df['quantity']).round(2)

# Extra useful columns
df['year']  = df['order_date'].dt.year
df['month'] = df['order_date'].dt.month
df['month_name'] = df['order_date'].dt.strftime('%B')
df['day_of_week'] = df['order_date'].dt.day_name()
df['quarter'] = df['order_date'].dt.quarter

print(f"\n[DERIVE] New columns: {['revenue','year','month','month_name','day_of_week','quarter']}")

# ─── Step 5: Format date column ────────────────────────────
df['order_date_str'] = df['order_date'].dt.strftime('%Y-%m-%d')

# ─── Step 6: Basic stats using NumPy ───────────────────────
print("\n[STATS] Summary statistics:")
print(f"  Total revenue      : ${np.sum(df['revenue'].values):,.2f}")
print(f"  Avg order value    : ${np.mean(df['revenue'].values):,.2f}")
print(f"  Median order value : ${np.median(df['revenue'].values):,.2f}")
print(f"  Std dev revenue    : ${np.std(df['revenue'].values):,.2f}")
print(f"  Max single order   : ${np.max(df['revenue'].values):,.2f}")
print(f"  Min single order   : ${np.min(df['revenue'].values):,.2f}")

# ─── Step 7: Validate — no negatives ───────────────────────
assert (df['price']    >= 0).all(), "Negative prices found!"
assert (df['quantity'] >  0).all(), "Zero/negative quantities found!"
assert (df['revenue']  >= 0).all(), "Negative revenue found!"
print("\n[VALIDATE] All checks passed.")

# ─── Step 8: Final cleaned DataFrame ──────────────────────
print(f"\n[FINAL] Cleaned shape : {df.shape}")
print(f"[FINAL] Columns       : {list(df.columns)}")
print(f"\nSample (cleaned):\n{df.head(3)}")

# ─── Step 9: Upload cleaned CSV to S3 /processed/ ─────────
# Save as CSV (Glue-compatible)
csv_buffer = io.StringIO()
df.to_csv(csv_buffer, index=False)
s3.put_object(
    Bucket=BUCKET,
    Key='processed/sales_cleaned.csv',
    Body=csv_buffer.getvalue(),
    ContentType='text/csv'
)
print(f"\n[UPLOAD] CSV  --> s3://{BUCKET}/processed/sales_cleaned.csv")

# Save as Parquet (efficient for downstream ECS job)
parquet_buffer = io.BytesIO()
df.to_parquet(parquet_buffer, index=False, engine='pyarrow')
parquet_buffer.seek(0)
s3.put_object(
    Bucket=BUCKET,
    Key='processed/sales_cleaned.parquet',
    Body=parquet_buffer.getvalue(),
    ContentType='application/octet-stream'
)
print(f"[UPLOAD] Parquet --> s3://{BUCKET}/processed/sales_cleaned.parquet")

# ─── Step 10: Verify output ────────────────────────────────
response = s3.list_objects_v2(Bucket=BUCKET, Prefix='processed/')
print("\n[VERIFY] Files in S3 /processed/:")
for obj in response.get('Contents', []):
    print(f"  {obj['Key']}  ({obj['Size']/1024:.1f} KB)")

job.commit()
print("\nGlue ETL Job complete!")