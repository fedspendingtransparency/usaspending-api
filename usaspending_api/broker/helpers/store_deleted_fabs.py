import boto3
import csv
import logging
import io
import time
from datetime import datetime, timezone

from django.conf import settings


logger = logging.getLogger("script")


def _rows_to_csv(ids_to_delete: list[str]) -> str:
    buffer = io.StringIO()
    writer = csv.writer(buffer, quoting=csv.QUOTE_ALL)
    writer.writerow(["afa_generated_unique"])

    for afa_id in ids_to_delete:
        writer.writerow([afa_id])

    return buffer.getvalue()


def store_deleted_fabs(ids_to_delete: list[str]) -> None:
    seconds = int(time.time())  # adds enough uniqueness to filename
    file_name = f"{datetime.now(timezone.utc).strftime('%Y-%m-%d')}_FABSdeletions_{seconds}.csv"
    contents = _rows_to_csv(ids_to_delete)

    if settings.IS_LOCAL:
        file_path = settings.CSV_LOCAL_PATH + file_name
        logger.info(f"storing deleted transaction IDs at: {file_path}")
        with open(file_path, "w", newline="") as f:
            f.write(contents)
    else:
        logger.info("Uploading FABS delete data to S3 bucket")
        s3client = boto3.client("s3", region_name=settings.USASPENDING_AWS_REGION)
        s3client.put_object(
            Bucket=settings.DELETED_TRANSACTION_JOURNAL_FILES,
            Key=file_name,
            Body=contents.encode("utf-8")
        )
