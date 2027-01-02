import asyncio

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from worker.config import Settings
from worker.errors import PermanentError, TemporaryError


class Storage:
    def __init__(self, settings: Settings):
        self._bucket = settings.s3_bucket
        self._client = boto3.client(
            "s3",
            endpoint_url=settings.s3_endpoint,
            aws_access_key_id=settings.s3_access_key.get_secret_value(),
            aws_secret_access_key=settings.s3_secret_key.get_secret_value(),
            region_name="us-east-1",
            config=Config(
                connect_timeout=5,
                read_timeout=30,
                retries={"max_attempts": 2},
                s3={"addressing_style": "path"},
            ),
        )

    async def get(self, key: str) -> bytes:
        def run() -> bytes:
            return self._client.get_object(Bucket=self._bucket, Key=key)["Body"].read()

        try:
            return await asyncio.to_thread(run)
        except ClientError as error:
            if error.response["Error"]["Code"] in ("NoSuchKey", "404"):
                raise PermanentError("file_missing", "The uploaded file was not found.") from error
            raise TemporaryError("storage_unavailable", "The file could not be loaded.") from error
        except BotoCoreError as error:
            raise TemporaryError("storage_unavailable", "The file could not be loaded.") from error
