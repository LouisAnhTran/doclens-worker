import asyncio
import json
import os
import uuid
from pathlib import Path

import aio_pika
import jsonschema
import pytest
from psycopg_pool import AsyncConnectionPool

from worker import main
from worker.errors import PermanentError, TemporaryError
from worker.handler import Handler
from worker.jobs import JobStore

CONTRACT = Path("tests/contracts/extraction-job.schema.json")
SOURCE = Path("../doclens-infra/contracts/extraction-job.schema.json")
RESULT = {"Total": 12.5, "Issued on": "2026-03-04"}


class FakeExtractor:
    def __init__(self, *_):
        self.error, self.calls, self.during = None, 0, None

    async def extract(self, data, mime_type, fields):
        self.calls += 1
        assert [f.name for f in fields] == ["Total", "Issued on"]
        if self.during:
            await self.during()
        if self.error:
            raise self.error
        return RESULT

    async def close(self):
        pass


@pytest.fixture
def extractor():
    return FakeExtractor()


@pytest.fixture
async def store():
    async with AsyncConnectionPool(os.environ["DATABASE_URL"], min_size=1, open=False) as pool:
        yield JobStore(pool)


@pytest.fixture
def handler(store, storage, extractor, exchange):
    return Handler(store, storage, extractor, exchange, max_attempts=3)


@pytest.fixture
def send(exchange):
    async def run(job_id, body=None):
        body = body or {"version": 1, "job_id": str(job_id), "traceparent": None}
        raw = body if isinstance(body, bytes) else json.dumps(body).encode()
        await exchange.publish(aio_pika.Message(raw), routing_key="extraction.jobs")

    return run


@pytest.fixture
def deliver(send, queues, handler):
    """Sends a message and lets the handler deal with it once."""

    async def run(job_id, body=None):
        await send(job_id, body)
        await handler(await queues["jobs"].get(timeout=5))

    return run


async def waiting(queues) -> dict:
    """Counts messages by queue, leaving out the empty ones."""
    await asyncio.sleep(0.2)
    counts = {}
    for name, queue in queues.items():
        count = await count_in(queue)
        if count:
            counts[name] = count
    return counts


async def count_in(queue) -> int:
    fresh = await queue.channel.get_underlay_channel()
    return (await fresh.queue_declare(queue.name, passive=True)).message_count


def test_contract_copy_is_current():
    if not SOURCE.exists():
        pytest.skip("doclens-infra is not next to this repo")
    assert CONTRACT.read_text() == SOURCE.read_text()


async def test_success(deliver, jobs, queues):
    job = jobs.create()
    await deliver(job)
    assert jobs.get(job) == {
        "status": "completed",
        "attempts": 1,
        "result": RESULT,
        "error_code": None,
    }
    assert await waiting(queues) == {}


async def test_temporary_errors_wait_longer_each_time_then_fail(deliver, jobs, queues, extractor):
    extractor.error = TemporaryError("vlm_timeout", "slow")
    job = jobs.create()
    await deliver(job)
    assert (jobs.get(job)["status"], await waiting(queues)) == ("queued", {"retry.1": 1})
    retry = await queues["retry.1"].get(no_ack=True)
    jsonschema.validate(json.loads(retry.body), json.loads(CONTRACT.read_text()))
    await deliver(job)
    assert await waiting(queues) == {"retry.2": 1}
    await queues["retry.2"].purge()
    await deliver(job)
    assert (jobs.get(job)["status"], jobs.get(job)["error_code"]) == ("failed", "vlm_timeout")
    assert await waiting(queues) == {"dead": 1}


async def test_permanent_error_fails_at_once(deliver, jobs, queues, extractor):
    extractor.error = PermanentError("vlm_config", "bad key")
    job = jobs.create()
    await deliver(job)
    assert (jobs.get(job)["status"], jobs.get(job)["attempts"]) == ("failed", 1)
    assert await waiting(queues) == {}


async def test_missing_file_and_unexpected_errors(deliver, jobs, queues, extractor):
    missing = jobs.create(data=b"")
    await deliver(missing)
    assert jobs.get(missing)["error_code"] == "file_missing"
    extractor.error = RuntimeError("a bug")
    job = jobs.create()
    await deliver(job)
    assert (jobs.get(job)["status"], jobs.get(job)["error_code"]) == ("queued", "internal_error")


async def test_finished_or_deleted_jobs_are_skipped(deliver, jobs, queues, extractor):
    job = jobs.create()
    await deliver(job)
    await deliver(job)
    await deliver(uuid.uuid4())
    assert extractor.calls == 1
    assert await waiting(queues) == {}


async def test_job_that_keeps_crashing_the_worker_is_set_aside(deliver, jobs, queues, extractor):
    job = jobs.create()
    jobs.update(job, status="processing", attempts=3)  # three attempts, none finished
    await deliver(job)
    assert (jobs.get(job)["status"], jobs.get(job)["error_code"]) == ("failed", "worker_crashed")
    assert extractor.calls == 0
    assert await waiting(queues) == {"dead": 1}


async def test_late_result_does_not_overwrite_a_newer_attempt(deliver, jobs, extractor):
    job = jobs.create()

    async def another_worker_takes_over():
        jobs.update(job, attempts=2)

    extractor.during = another_worker_takes_over
    await deliver(job)
    assert (jobs.get(job)["status"], jobs.get(job)["result"]) == ("processing", None)


@pytest.mark.parametrize("body", [b"not json", b"[]", b"{}", b'{"job_id": "x"}'])
async def test_invalid_messages_go_to_the_dead_letter_queue(deliver, jobs, queues, body):
    await deliver(None, body)
    assert await waiting(queues) == {"dead": 1}


async def test_job_returns_to_the_queue_when_the_database_is_down(
    send, queues, jobs, handler, monkeypatch
):
    monkeypatch.setattr("worker.handler.PAUSE_SECONDS", 0)

    async def broken(*_):
        raise ConnectionError("database is down")

    monkeypatch.setattr(handler._jobs, "claim", broken)
    job = jobs.create()
    await send(job)
    await handler(await queues["jobs"].get(timeout=5))
    assert await waiting(queues) == {"jobs": 1}
    assert jobs.get(job)["status"] == "queued"


async def test_stopping_finishes_the_current_job_and_leaves_the_rest(
    send, queues, jobs, extractor, monkeypatch
):
    monkeypatch.setattr(main, "Extractor", lambda *_: extractor)
    started = asyncio.Event()

    async def slow():
        started.set()
        await asyncio.sleep(1)

    extractor.during = slow
    first, second = jobs.create(), jobs.create()
    await send(first)
    await send(second)
    stop = asyncio.Event()
    worker = asyncio.create_task(main.run(stop))
    await asyncio.wait_for(started.wait(), 10)
    stop.set()
    await asyncio.wait_for(worker, 10)
    assert jobs.get(first)["status"] == "completed"
    assert (jobs.get(second)["status"], jobs.get(second)["attempts"]) == ("queued", 0)
    assert await waiting(queues) == {"jobs": 1}
