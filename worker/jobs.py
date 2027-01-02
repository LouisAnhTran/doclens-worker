"""Job records. This worker's database user may only update a job's progress columns."""

import uuid
from dataclasses import dataclass

from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from worker.values import Field


@dataclass(frozen=True)
class Work:
    attempt: int
    waited_seconds: float
    file_key: str
    mime_type: str
    fields: list[Field]


class JobStore:
    def __init__(self, pool: AsyncConnectionPool):
        self._pool = pool

    async def claim(self, job_id: uuid.UUID, max_attempts: int) -> Work | None:
        """Counts the attempt before any work starts, so a crash still uses one up.

        Returns None when there is nothing to do: the job is gone, finished or out of attempts.
        """
        async with self._pool.connection() as connection:
            row = await (
                await connection.execute(
                    """
                    UPDATE jobs j
                    SET status = 'processing', attempts = attempts + 1, started_at = now()
                    FROM documents d
                    WHERE j.id = %s AND d.id = j.document_id
                      AND j.status IN ('queued', 'processing') AND j.attempts < %s
                    RETURNING j.attempts, extract(epoch FROM now() - j.queued_at)::float,
                              d.file_key, d.mime_type, d.model_id
                    """,
                    (job_id, max_attempts),
                )
            ).fetchone()
            if row is None:
                return None
            fields = await (
                await connection.execute(
                    "SELECT name, type, description FROM fields WHERE model_id = %s"
                    " ORDER BY position",
                    (row[4],),
                )
            ).fetchall()
        return Work(row[0], row[1], row[2], row[3], [Field(*f) for f in fields])

    async def complete(self, job_id: uuid.UUID, attempt: int, result: dict) -> bool:
        return await self._finish(job_id, attempt, "completed", result=result)

    async def fail(self, job_id: uuid.UUID, attempt: int, code: str, message: str) -> bool:
        return await self._finish(job_id, attempt, "failed", code=code, message=message)

    async def _finish(self, job_id, attempt, status, result=None, code=None, message=None) -> bool:
        """Matches the attempt number, so a slow worker cannot overwrite a newer attempt."""
        async with self._pool.connection() as connection:
            cursor = await connection.execute(
                """
                UPDATE jobs SET status = %s, result = %s, error_code = %s, error_message = %s,
                                finished_at = now()
                WHERE id = %s AND status = 'processing' AND attempts = %s
                """,
                (status, None if result is None else Jsonb(result), code, message, job_id, attempt),
            )
            return cursor.rowcount == 1

    async def wait_for_retry(
        self, job_id: uuid.UUID, attempt: int, code: str, message: str
    ) -> bool:
        async with self._pool.connection() as connection:
            cursor = await connection.execute(
                "UPDATE jobs SET status = 'queued', error_code = %s, error_message = %s"
                " WHERE id = %s AND status = 'processing' AND attempts = %s",
                (code, message, job_id, attempt),
            )
            return cursor.rowcount == 1

    async def fail_if_exhausted(self, job_id: uuid.UUID, max_attempts: int) -> bool:
        """A job still marked as running with no attempts left means the worker kept crashing."""
        async with self._pool.connection() as connection:
            cursor = await connection.execute(
                """
                UPDATE jobs SET status = 'failed', error_code = 'worker_crashed',
                                error_message = 'Processing stopped unexpectedly each time.',
                                finished_at = now()
                WHERE id = %s AND status IN ('queued', 'processing') AND attempts >= %s
                """,
                (job_id, max_attempts),
            )
            return cursor.rowcount == 1
