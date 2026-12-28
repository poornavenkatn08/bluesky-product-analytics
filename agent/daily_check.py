"""Lambda function: check every finished day once and save its verdict to S3.

A saved verdict is never overwritten, so the record cannot be changed after the fact.
"""
import json
import os

import boto3
from botocore.exceptions import ClientError

from checks import check_all

BUCKET = os.environ["BUCKET"]


def handler(event, context):
    s3 = boto3.client("s3")
    days = json.loads(s3.get_object(Bucket=BUCKET, Key="daily/daily.json")["Body"].read())
    new = []
    for result in check_all(days):
        try:
            s3.put_object(Bucket=BUCKET, Key=f"verdicts/{result['day']}.json", Body=json.dumps(result),
                          ContentType="application/json", IfNoneMatch="*")
        except ClientError as error:
            if error.response["Error"]["Code"] != "PreconditionFailed":
                raise
        else:
            new.append(result)
    summary = {"latest_day": days[-1]["day"], "new_verdicts": new}
    print(json.dumps(summary))
    return summary
