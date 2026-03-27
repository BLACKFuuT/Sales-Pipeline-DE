FROM python:3.11-slim

WORKDIR /ecs-processor

RUN apt-get update && apt-get install -y gcc && rm -rf /var/lib/apt/lists/*

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY ecs_process.py .

ENV BUCKET_NAME=my-pipeline-bucket-2026
ENV GLUE_DATABASE=sales_pipeline_db
ENV GLUE_TABLE=processed_sales_cleaned_parquet
ENV OUTPUT_PATH=analytics/
ENV AWS_REGION=ap-south-1

CMD ["python", "ecs_process.py"]
