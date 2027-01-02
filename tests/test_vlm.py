import asyncio
import json

import pytest

from worker.errors import PermanentError, TemporaryError
from worker.values import Field
from worker.vlm import Extractor, build_schema

FIELDS = [
    Field('Total "due"', "number", "Final amount"),
    Field("Issued on", "date"),
    Field("Paid", "boolean"),
]
GOOD = {"field_1": 12.5, "field_2": "2026-03-04", "field_3": None}


class FakeClaude:
    """A small HTTP server in place of the Claude API, so the real SDK is exercised."""

    def __init__(self):
        self.status, self.body, self.delay, self.requests = 200, self.answer(GOOD), 0, []

    @staticmethod
    def answer(values, stop_reason="end_turn"):
        return {
            "id": "msg_1",
            "type": "message",
            "role": "assistant",
            "model": "claude-sonnet-5-5",
            "content": [{"type": "text", "text": json.dumps(values)}],
            "stop_reason": stop_reason,
            "stop_sequence": None,
            "usage": {"input_tokens": 10, "output_tokens": 5},
        }

    async def serve(self, reader, writer):
        head = (await reader.readuntil(b"\r\n\r\n")).decode().lower()
        length = int(head.split("content-length:")[1].split("\r\n")[0])
        self.requests.append(json.loads(await reader.readexactly(length)))
        await asyncio.sleep(self.delay)
        body = json.dumps(self.body).encode()
        writer.write(
            f"HTTP/1.1 {self.status} X\r\ncontent-type: application/json\r\n"
            f"content-length: {len(body)}\r\nconnection: close\r\n\r\n".encode()
            + body
        )
        await writer.drain()
        writer.close()


@pytest.fixture
async def claude():
    fake = FakeClaude()
    server = await asyncio.start_server(fake.serve, "127.0.0.1", 0)
    fake.url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"
    yield fake
    server.close()


@pytest.fixture
async def extractor(claude):
    client = Extractor("key", "claude-sonnet-5-5", 0.5, 1000, claude.url)
    yield client
    await client.close()


async def test_answer_is_mapped_back_to_field_names(extractor, claude):
    result = await extractor.extract(b"%PDF-", "application/pdf", FIELDS)
    assert result == {'Total "due"': 12.5, "Issued on": "2026-03-04", "Paid": None}
    request = claude.requests[0]
    assert request["model"] == "claude-sonnet-5-5"
    assert request["messages"][0]["content"][0]["type"] == "document"
    assert "tools" not in request


async def test_images_are_sent_as_images(extractor, claude):
    await extractor.extract(b"x", "image/png", FIELDS)
    block = claude.requests[0]["messages"][0]["content"][0]
    assert (block["type"], block["source"]["media_type"]) == ("image", "image/png")


def test_schema_allows_null_and_nothing_extra():
    schema = build_schema(FIELDS)
    assert schema["additionalProperties"] is False
    assert schema["required"] == ["field_1", "field_2", "field_3"]
    assert schema["properties"]["field_1"]["type"] == ["number", "null"]


@pytest.mark.parametrize(
    ("status", "error", "code"),
    [
        (400, PermanentError, "vlm_rejected"),
        (401, PermanentError, "vlm_config"),
        (403, PermanentError, "vlm_config"),
        (404, PermanentError, "vlm_config"),
        (413, PermanentError, "vlm_rejected"),
        (429, TemporaryError, "vlm_rate_limited"),
        (500, TemporaryError, "vlm_unavailable"),
        (529, TemporaryError, "vlm_unavailable"),
    ],
)
async def test_api_errors(extractor, claude, status, error, code):
    claude.status = status
    claude.body = {"type": "error", "error": {"type": "some_error", "message": "x"}}
    with pytest.raises(error) as caught:
        await extractor.extract(b"x", "image/png", FIELDS)
    assert caught.value.code == code
    assert len(claude.requests) == 1  # the SDK must not retry by itself


async def test_slow_model_times_out(extractor, claude):
    claude.delay = 2
    with pytest.raises(TemporaryError) as caught:
        await extractor.extract(b"x", "image/png", FIELDS)
    assert caught.value.code == "vlm_timeout"


@pytest.mark.parametrize(
    ("body", "error", "code"),
    [
        (FakeClaude.answer(GOOD, "max_tokens"), TemporaryError, "vlm_incomplete"),
        (FakeClaude.answer(GOOD, "refusal"), PermanentError, "vlm_refused"),
        (FakeClaude.answer(GOOD | {"field_1": "12"}), TemporaryError, "vlm_bad_answer"),
        (FakeClaude.answer(GOOD | {"field_2": "4/3/26"}), TemporaryError, "vlm_bad_answer"),
        (FakeClaude.answer({"field_1": 1}), TemporaryError, "vlm_bad_answer"),
        (FakeClaude.answer([]), TemporaryError, "vlm_bad_answer"),
    ],
    ids=["cut short", "refused", "text number", "bad date", "missing", "not an object"],
)
async def test_unusable_answers(extractor, claude, body, error, code):
    claude.body = body
    with pytest.raises(error) as caught:
        await extractor.extract(b"x", "image/png", FIELDS)
    assert caught.value.code == code
