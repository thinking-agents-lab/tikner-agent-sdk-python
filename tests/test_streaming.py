"""Tests for the line buffer and the streaming mode (--input-format stream-json)."""

import json
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import anyio
import pytest

from tikner_agent_sdk import TiknerSDKClient
from tikner_agent_sdk._errors import CLIConnectionError, CLIJSONDecodeError
from tikner_agent_sdk._internal.transport.subprocess_cli import SubprocessCLITransport
from tikner_agent_sdk.types import TiknerCodeOptions


class FakeStream:
    """A stdout that gives the text in the chunks given."""

    def __init__(self, chunks: list[str]) -> None:
        self._chunks = chunks

    def __aiter__(self) -> "FakeStream":
        return self

    async def __anext__(self) -> str:
        if not self._chunks:
            raise StopAsyncIteration
        return self._chunks.pop(0)


async def _empty() -> Any:
    return
    yield {}  # type: ignore[unreachable]


def _transport_reading(chunks: list[str]) -> SubprocessCLITransport:
    transport = SubprocessCLITransport(
        prompt="test", options=TiknerCodeOptions(), cli_path="/usr/bin/tikner"
    )
    process = MagicMock()
    process.returncode = 0
    process.wait = AsyncMock()
    transport._process = process
    transport._stdout_stream = FakeStream(chunks)  # type: ignore[assignment]
    transport._stderr_stream = None
    return transport


async def _read(transport: SubprocessCLITransport) -> list[dict[str, Any]]:
    return [message async for message in transport.receive_messages()]


class TestLineBuffer:
    def test_message_split_across_chunks(self):
        line = json.dumps({"type": "assistant", "message": {"content": []}})
        transport = _transport_reading([line[:10], line[10:25], line[25:] + "\n"])
        assert anyio.run(_read, transport) == [json.loads(line)]

    def test_several_messages_in_one_chunk(self):
        first = json.dumps({"type": "system", "subtype": "init"})
        second = json.dumps({"type": "result", "subtype": "success"})
        transport = _transport_reading([first + "\n" + second + "\n"])
        assert anyio.run(_read, transport) == [json.loads(first), json.loads(second)]

    def test_last_line_without_newline(self):
        line = json.dumps({"type": "result", "subtype": "success"})
        transport = _transport_reading([line[:5], line[5:]])
        assert anyio.run(_read, transport) == [json.loads(line)]

    def test_text_that_is_not_json_is_skipped(self):
        line = json.dumps({"type": "result"})
        transport = _transport_reading(["a note\n", line + "\n"])
        assert anyio.run(_read, transport) == [json.loads(line)]

    def test_broken_json_line_raises(self):
        transport = _transport_reading(['{"type": "result", \n'])
        with pytest.raises(CLIJSONDecodeError):
            anyio.run(_read, transport)


class TestStreamingMode:
    def test_command_reads_stdin(self):
        transport = SubprocessCLITransport(
            prompt=_empty(), options=TiknerCodeOptions(), cli_path="/usr/bin/tikner"
        )
        cmd = transport._build_command()
        assert cmd[cmd.index("--input-format") + 1] == "stream-json"
        assert cmd[cmd.index("--output-format") + 1] == "stream-json"
        assert "--print" not in cmd

    def test_send_request_and_interrupt_write_json_lines(self):
        async def _test() -> list[dict[str, Any]]:
            transport = SubprocessCLITransport(
                prompt=_empty(), options=TiknerCodeOptions(), cli_path="/usr/bin/tikner"
            )
            stdin = MagicMock()
            stdin.send = AsyncMock()
            transport._stdin_stream = stdin
            await transport.send_request(
                [{"type": "user", "message": {"role": "user", "content": "hi"}}], {}
            )
            await transport.interrupt()
            return [json.loads(call.args[0]) for call in stdin.send.call_args_list]

        sent = anyio.run(_test)
        assert sent[0]["message"]["content"] == "hi"
        assert sent[1]["type"] == "control_request"
        assert sent[1]["request"] == {"subtype": "interrupt"}

    def test_send_request_needs_streaming_mode(self):
        transport = SubprocessCLITransport(
            prompt="test", options=TiknerCodeOptions(), cli_path="/usr/bin/tikner"
        )
        with pytest.raises(CLIConnectionError):
            anyio.run(transport.send_request, [], {})

    def test_client_connects_in_streaming_mode(self):
        async def _test() -> tuple[list[str], Any]:
            with patch("anyio.open_process") as open_process:
                process = MagicMock()
                process.returncode = None
                process.terminate = MagicMock()
                process.wait = AsyncMock()
                process.stdin = MagicMock()
                process.stdin.send = AsyncMock()
                process.stdin.aclose = AsyncMock()
                process.stdout = None  # nothing to read in this test
                process.stderr = None
                open_process.return_value = process
                with patch(
                    "tikner_agent_sdk._internal.transport.subprocess_cli.SubprocessCLITransport._find_cli",
                    return_value="/usr/bin/tikner",
                ):
                    async with TiknerSDKClient() as client:
                        await client.send_message("hello")
                return open_process.call_args.args[0], process.stdin.send

        cmd, send = anyio.run(_test)
        assert "--input-format" in cmd and "--print" not in cmd
        line = json.loads(send.call_args.args[0].decode())
        assert line["message"]["content"] == "hello"
