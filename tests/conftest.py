"""Tests use the real Postgres, RabbitMQ and MinIO from doclens-infra. Only Claude is faked.

The tables must already exist in doclens_test: run the doclens-api tests once to create them.
"""

import io
import os
import uuid

import aio_pika
import psycopg
import pytest
from dotenv import dotenv_values
from PIL import Image

local = {**dotenv_values(".env"), **os.environ}
os.environ.update(
    DATABASE_URL=local["DATABASE_URL"].rsplit("/", 1)[0] + "/doclens_test",
    RABBITMQ_URL=local["RABBITMQ_URL"].rsplit("/", 1)[0] + "/doclens_test",
    S3_ENDPOINT=local["S3_ENDPOINT"],
    S3_ACCESS_KEY=local["S3_ACCESS_KEY"],
    S3_SECRET_KEY=local["S3_SECRET_KEY"],
    S3_BUCKET="doclens-test",
    ANTHROPIC_API_KEY="test-key",
)
ADMIN_URL = local["TEST_ADMIN_DATABASE_URL"]
QUEUES = ("jobs", "retry.1", "retry.2", "dead")

from worker.config import get_settings  # noqa: E402
from worker.storage import Storage  # noqa: E402


@pytest.fixture(scope="session")
def admin():
    with psycopg.connect(ADMIN_URL, autocommit=True) as connection:
        yield connection


@pytest.fixture(scope="session")
def storage():
    store = Storage(get_settings())
    try:
        store._client.head_bucket(Bucket="doclens-test")
    except Exception:
        store._client.create_bucket(Bucket="doclens-test")
    return store


@pytest.fixture(scope="session")
async def channel():
    connection = await aio_pika.connect(os.environ["RABBITMQ_URL"])
    yield await connection.channel(publisher_confirms=True, on_return_raises=True)
    await connection.close()


@pytest.fixture
async def exchange(channel):
    return await channel.get_exchange("doclens")


@pytest.fixture
async def queues(channel):
    found = {name: await channel.get_queue(f"extraction.{name}") for name in QUEUES}
    for queue in found.values():
        await queue.purge()
    yield found
    for queue in found.values():
        await queue.purge()


def make_png(size=(40, 40)) -> bytes:
    buffer = io.BytesIO()
    Image.new("RGB", size, "white").save(buffer, "PNG")
    return buffer.getvalue()


class Jobs:
    """Creates jobs the way the API does, and reads them back."""

    def __init__(self, admin, storage):
        self._admin = admin
        self._storage = storage

    def create(self, data: bytes | None = None, mime_type="image/png") -> uuid.UUID:
        user, model, document, job = (uuid.uuid4() for _ in range(4))
        key = f"models/{model}/documents/{document}"
        run = self._admin.execute
        run("INSERT INTO users VALUES (%s, %s, 'a@example.com', 'A')", (user, str(user)))
        run("INSERT INTO models (id, user_id, name) VALUES (%s, %s, 'M')", (model, user))
        for i, (name, kind) in enumerate([("Total", "number"), ("Issued on", "date")], start=1):
            run(
                "INSERT INTO fields VALUES (%s, %s, %s, '', %s, %s)",
                (uuid.uuid4(), model, name, kind, i),
            )
        run(
            "INSERT INTO documents VALUES (%s, %s, 'a.png', %s, %s, 1, 1)",
            (document, model, key, mime_type),
        )
        run(
            "INSERT INTO jobs (id, document_id, status, attempts) VALUES (%s, %s, 'queued', 0)",
            (job, document),
        )
        if data != b"":
            self._storage._client.put_object(
                Bucket="doclens-test", Key=key, Body=data or make_png()
            )
        return job

    def get(self, job_id) -> dict:
        cursor = self._admin.execute(
            "SELECT status, attempts, result, error_code FROM jobs WHERE id = %s", (job_id,)
        )
        return dict(
            zip(("status", "attempts", "result", "error_code"), cursor.fetchone(), strict=True)
        )

    def update(self, job_id, **values) -> None:
        for column, value in values.items():
            self._admin.execute(f"UPDATE jobs SET {column} = %s WHERE id = %s", (value, job_id))


@pytest.fixture
def jobs(admin, storage):
    admin.execute("TRUNCATE users CASCADE")
    return Jobs(admin, storage)
