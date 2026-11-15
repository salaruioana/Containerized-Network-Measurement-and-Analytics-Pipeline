"""Print one object of the pipeline buckets (evidence for the object store test).

Runs inside any service container, which has boto3 and the S3 environment:

    docker compose exec -T api-gateway python - measurements h1-h2/m-….json < scripts/get_object.py
    kubectl exec -i -n aic deploy/api-gateway -- python - reports r-….json < scripts/get_object.py
"""

import json
import os
import sys

import boto3

bucket, key = sys.argv[1:3]

s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["S3_ENDPOINT"],
    region_name=os.environ.get("S3_REGION", "garage"),
    aws_access_key_id=os.environ["S3_ACCESS_KEY"],
    aws_secret_access_key=os.environ["S3_SECRET_KEY"],
)

response = s3.get_object(Bucket=bucket, Key=key)
print(f"{bucket}/{key}  ({response['ContentLength']} B, {response['ContentType']})")
print(json.dumps(json.loads(response["Body"].read()), indent=2))
