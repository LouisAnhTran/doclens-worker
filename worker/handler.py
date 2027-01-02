"""Takes one message from the queue and sees the job through to an outcome."""

import asyncio
import json
import logging
import time
import uuid

import aio_pika
from opentelemetry import propagate
from opentelemetry.trace import Status, StatusCode

from worker.errors import JobError, PermanentError, TemporaryError
from worker.images import prepare
from worker.jobs import JobStore, Work
from worker.telemetry import job_results, tracer, wait_seconds, work_seconds

log = logging.getLogger(__name__)
EXCHANGE = "doclens"
PAUSE_SECONDS = 5


class Handler:
    def __init__(self, jobs: JobStore, storage, extractor, exchange, max_attempts: int):
        self._jobs = jobs
        self._storage = storage
        self._extractor = extractor
        self._exchange = exchange
        self._max_attempts = max_attempts

    async def __call__(self, message: aio_pika.abc.AbstractIncomingMessage) -> None:
        """Acknowledges only after the outcome is saved, so a crash means redelivery."""
        try:
            body = json.loads(message.body)
            job_id = uuid.UUID(body["job_id"])
        except (ValueError, KeyError, TypeError, AttributeError):
            log.error("message is not a valid job")
            await message.reject(requeue=False)  # goes to extraction.dead
            return

        parent = propagate.extract({"traceparent": body.get("traceparent") or ""})
        with tracer.start_as_current_span("extract document", context=parent) as span:
            span.set_attribute("job.id", str(job_id))
            try:
                dead = await self._process(job_id, message.body, span)
            except Exception:
                # The outcome could not be saved, for example because the database is down.
                log.exception("job returned to the queue", extra={"job_id": str(job_id)})
                await asyncio.sleep(PAUSE_SECONDS)
                await message.nack(requeue=True)
                return
            if dead:
                await message.reject(requeue=False)
            else:
                await message.ack()

    async def _process(self, job_id: uuid.UUID, body: bytes, span) -> bool:
        """Returns True when the message belongs in the dead-letter queue."""
        work = await self._jobs.claim(job_id, self._max_attempts)
        if work is None:
            if await self._jobs.fail_if_exhausted(job_id, self._max_attempts):
                log.error(
                    "job failed", extra={"job_id": str(job_id), "error_code": "worker_crashed"}
                )
                job_results.add(1, {"outcome": "failed", "error_code": "worker_crashed"})
                return True
            log.info("nothing to do", extra={"job_id": str(job_id)})
            return False

        extra = {"job_id": str(job_id), "attempt": work.attempt}
        span.set_attribute("job.attempt", work.attempt)
        if work.attempt == 1:
            wait_seconds.record(work.waited_seconds)
        log.info("job started", extra=extra)
        started = time.monotonic()
        try:
            result = await self._extract(work)
        except Exception as error:
            return await self._handle_error(job_id, work, body, error, extra, span)
        finally:
            seconds = round(time.monotonic() - started, 3)
            work_seconds.record(seconds)
        saved = await self._jobs.complete(job_id, work.attempt, result)
        job_results.add(1, {"outcome": "completed"})
        log.info(
            "job completed" if saved else "result ignored, job has moved on",
            extra=extra | {"seconds": seconds},
        )
        return False

    async def _extract(self, work: Work) -> dict:
        with tracer.start_as_current_span("load file"):
            data = await self._storage.get(work.file_key)
            data, mime_type = await asyncio.to_thread(prepare, data, work.mime_type)
        with tracer.start_as_current_span("call model"):
            return await self._extractor.extract(data, mime_type, work.fields)

    async def _handle_error(self, job_id, work, body, error, extra, span) -> bool:
        if not isinstance(error, JobError):
            log.error("unexpected error", extra=extra, exc_info=error)
            error = TemporaryError("internal_error", "Something went wrong while processing.")
        span.set_status(Status(StatusCode.ERROR, error.code))
        extra = extra | {"error_code": error.code}

        if isinstance(error, TemporaryError) and work.attempt < self._max_attempts:
            if await self._jobs.wait_for_retry(job_id, work.attempt, error.code, error.message):
                await self._exchange.publish(
                    aio_pika.Message(
                        body,
                        content_type="application/json",
                        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
                    ),
                    routing_key=f"extraction.retry.{work.attempt}",
                    mandatory=True,
                    timeout=10,
                )
            job_results.add(1, {"outcome": "retry", "error_code": error.code})
            log.warning("job will be retried", extra=extra)
            return False

        await self._jobs.fail(job_id, work.attempt, error.code, error.message)
        job_results.add(1, {"outcome": "failed", "error_code": error.code})
        log.error("job failed", extra=extra)
        return not isinstance(error, PermanentError)
