import asyncio
import logging
import signal

import aio_pika
from psycopg_pool import AsyncConnectionPool

from worker import telemetry
from worker.config import get_settings
from worker.handler import EXCHANGE, Handler
from worker.jobs import JobStore
from worker.storage import Storage
from worker.vlm import Extractor

log = logging.getLogger("worker")
QUEUE = "extraction.jobs"


async def run(stop: asyncio.Event) -> None:
    s = get_settings()
    extractor = Extractor(
        s.anthropic_api_key.get_secret_value(),
        s.vlm_model,
        s.vlm_timeout_seconds,
        s.vlm_max_tokens,
        s.anthropic_base_url,
    )
    connection = await aio_pika.connect_robust(s.rabbitmq_url.get_secret_value())
    pool = AsyncConnectionPool(
        s.database_url.get_secret_value(),
        min_size=1,
        max_size=4,
        open=False,
        check=AsyncConnectionPool.check_connection,
    )
    async with connection, pool:
        channel = await connection.channel(publisher_confirms=True, on_return_raises=True)
        await channel.set_qos(prefetch_count=1)
        exchange = await channel.get_exchange(EXCHANGE)
        queue = await channel.get_queue(QUEUE)
        handler = Handler(JobStore(pool), Storage(s), extractor, exchange, s.max_attempts)

        busy = asyncio.Lock()

        async def handle(message):
            async with busy:
                if not stop.is_set():  # otherwise closing the connection returns it to the queue
                    await handler(message)

        tag = await queue.consume(handle)
        log.info("waiting for jobs")
        await stop.wait()
        log.info("stopping after the current job")
        await queue.cancel(tag)
        async with busy:
            pass
    await extractor.close()


async def main() -> None:
    shut_down_telemetry = telemetry.set_up()
    stop = asyncio.Event()
    for name in (signal.SIGTERM, signal.SIGINT):
        asyncio.get_running_loop().add_signal_handler(name, stop.set)
    try:
        await run(stop)
    finally:
        shut_down_telemetry()


if __name__ == "__main__":
    asyncio.run(main())
