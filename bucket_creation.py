import boto3

s3 = boto3.client("s3", region_name='ap-south-1')

bucket_name = 'my-pipeline-bucket-2026'

# Create the bucket
s3.create_bucket(
    Bucket=bucket_name,
    CreateBucketConfiguration={
        'LocationConstraint': 'ap-south-1'
    }
)

print("Bucket created")

# Create folders
folders = ['raw/', 'processed/', 'analytics/']

for folder in folders:
    s3.put_object(
        Bucket=bucket_name,
        Key=folder
    )
    
print("Folders created")


#  Verify (list objects)
response = s3.list_objects_v2(Bucket=bucket_name)

print("Bucket contents:")
if 'Contents' in response:
    for obj in response['Contents']:
        print(obj['Key'])
else:
    print("Bucket is empty")