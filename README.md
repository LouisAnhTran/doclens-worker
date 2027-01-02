# doclens-worker

The extraction worker for **DocLens**, a small platform that extracts chosen fields from documents.
It takes a job from RabbitMQ, asks Claude to read the document, checks the answer and saves it.
The jobs are created by [doclens-api](https://github.com/LouisAnhTran/doclens-api).

**Built with:** Python, aio-pika, psycopg, the Anthropic SDK, OpenTelemetry.

## What happens to a job

| Situation | Outcome |
|---|---|
| Success | Result saved, then the message is acknowledged |
| Timeout, rate limit, bad answer | Tried again after 10 s, then 60 s. After 3 attempts it fails and goes to the dead-letter queue |
| Wrong API key, unreadable file | Fails at once |
| Worker crashes | RabbitMQ delivers the job again. The attempt was already counted, so a bad file cannot loop forever |
| Same message twice | Skipped if the job is finished |
| A slow worker finishes after another took over | Its result is ignored |
| Worker is told to stop | Finishes the current job and leaves the rest in the queue |

## Reading documents

- Claude returns JSON that follows a schema built from the user's fields. Every value is then checked
  against its field type, because the schema alone does not guarantee it.
- A value that is not in the document is `null`.
- Document text is treated as data, and the model is given no tools, so instructions hidden in a
  document have nothing to act on.
- Logs and traces carry job IDs, never document content.

## Run it

Needs Python 3.13, plus the Postgres, RabbitMQ and storage used by the API.

```sh
python3.13 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
cp .env.example .env          # then fill it in
.venv/bin/python -m worker.main
```

## Test it

```sh
.venv/bin/ruff check . && .venv/bin/python -m pytest
```

The tests use real Postgres, RabbitMQ and storage. Only Claude is faked, by a small local server, so
the real SDK is used. Run the API's tests once first: they create the tables.
