import pandas as pd
import numpy as np
import boto3
import io
from datetime import datetime, timedelta

# ─── Config ───────────────────────────────────────────────
BUCKET_NAME = "my-pipeline-bucket-2026"   
NUM_RECORDS = 10000
RANDOM_SEED = 42
# ──────────────────────────────────────────────────────────

np.random.seed(RANDOM_SEED)

# ─── Product catalog ──────────────────────────────────────
products = {
    'Laptop':     (800, 1500),
    'Phone':      (300, 1200),
    'Tablet':     (200,  900),
    'Monitor':    (150,  800),
    'Keyboard':   ( 30,  200),
    'Mouse':      ( 15,  120),
    'Headphones': ( 50,  500),
    'Webcam':     ( 40,  300),
}
product_names = list(products.keys())
price_ranges  = list(products.values())

# ─── Generate data using NumPy ─────────────────────────────
chosen_idx  = np.random.randint(0, len(product_names), NUM_RECORDS)
chosen_prod = [product_names[i] for i in chosen_idx]

prices = np.array([
    np.round(np.random.uniform(price_ranges[i][0], price_ranges[i][1]), 2)
    for i in chosen_idx
])

quantities   = np.random.randint(1, 11, NUM_RECORDS)
customer_ids = np.random.randint(1001, 1201, NUM_RECORDS)

start_date   = datetime(2025, 1, 1)
date_offsets = np.random.randint(0, 365, NUM_RECORDS)
order_dates  = [(start_date + timedelta(days=int(d))).strftime('%Y-%m-%d')
                for d in date_offsets]

# ─── Build DataFrame with Pandas ──────────────────────────
df = pd.DataFrame({
    'order_id':    [f'ORD{i+1:05d}' for i in range(NUM_RECORDS)],
    'product':     chosen_prod,
    'price':       prices,
    'quantity':    quantities,
    'customer_id': [f'CUST{c}' for c in customer_ids],
    'order_date':  order_dates,
})

# Intentional nulls for Glue cleaning step
null_indices = np.random.choice(df.index, size=200, replace=False)
df.loc[null_indices[:100], 'price']    = np.nan
df.loc[null_indices[100:], 'quantity'] = np.nan

# ─── Print summary ─────────────────────────────────────────
print("=" * 45)
print("  Dataset Summary")
print("=" * 45)
print(f"Shape         : {df.shape}")
print(f"Columns       : {list(df.columns)}")
print(f"Null values   :\n{df.isnull().sum()}")
print(f"\nProduct counts:\n{df['product'].value_counts()}")
print(f"\nDate range    : {df['order_date'].min()} to {df['order_date'].max()}")
print(f"Avg price     : ${df['price'].mean():.2f}")
print(f"\nFirst 5 rows:\n{df.head()}")

# ─── Upload to S3 ─────────────────────────────────────────
s3 = boto3.client('s3', region_name='us-east-1')

# CSV upload
csv_buffer = io.StringIO()
df.to_csv(csv_buffer, index=False)
s3.put_object(
    Bucket=BUCKET_NAME,
    Key='raw/sales_data.csv',
    Body=csv_buffer.getvalue(),
    ContentType='text/csv'
)
print(f"\n[OK] CSV  --> s3://{BUCKET_NAME}/raw/sales_data.csv")

# JSON upload
json_buffer = io.StringIO()
df.to_json(json_buffer, orient='records', lines=True)
s3.put_object(
    Bucket=BUCKET_NAME,
    Key='raw/sales_data.json',
    Body=json_buffer.getvalue(),
    ContentType='application/json'
)
print(f"[OK] JSON --> s3://{BUCKET_NAME}/raw/sales_data.json")

# ─── Verify ────────────────────────────────────────────────
response = s3.list_objects_v2(Bucket=BUCKET_NAME, Prefix='raw/')
print("\nFiles now in S3 /raw/:")
for obj in response.get('Contents', []):
    print(f"  {obj['Key']}  ({obj['Size'] / 1024:.1f} KB)")

print("\nStep 1 complete!")