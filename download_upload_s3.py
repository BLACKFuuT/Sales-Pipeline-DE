import boto3

s3 = boto3.client("s3", region_name='ap-south-1')

bucket_name = 'my-pipeline-bucket-2026'

# download file
s3.download_file(bucket_name, 'lambda-layers/psycopg2-layer.zip', 'psycopg2-layer.zip')