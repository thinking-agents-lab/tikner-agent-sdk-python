"""Subprocess transport implementation using Tikner Code CLI."""

import contextlib
import json
import os
import shutil
from collections.abc import AsyncIterable, AsyncIterator
from pathlib import Path
from subprocess import PIPE
from typing import Any

import anyio
from anyio.abc import Process, TaskGroup
from anyio.streams.memory import MemoryObjectReceiveStream, MemoryObjectSendStream
from anyio.streams.text import TextReceiveStream, TextSendStream

from ..._errors import CLIConnectionError, CLINotFoundError, ProcessError
from ..._errors import CLIJSONDecodeError as SDKJSONDecodeError
from ...types import TiknerCodeOptions
from . import Transport


class SubprocessCLITransport(Transport):
    """Subprocess transport using Tikner Code CLI."""

    def __init__(
        self,
        prompt: str | AsyncIterable[dict[str, Any]],
        options: TiknerCodeOptions,
        cli_path: str | Path | None = None,
        close_stdin_after_prompt: bool = False,
    ):
        """prompt: a request (tikner --print), or a stream of messages
        (tikner --input-format stream-json: several messages in one process).
        close_stdin_after_prompt: with a stream, close stdin once it is sent, so
        that tikner ends after the last answer (query()). Left open, more
        messages can be sent with send_request (TiknerSDKClient)."""
        self._prompt = prompt
        self._is_streaming = not isinstance(prompt, str)
        self._close_stdin_after_prompt = close_stdin_after_prompt
        self._options = options
        self._cli_path = str(cli_path) if cli_path else self._find_cli()
        self._cwd = str(options.cwd) if options.cwd else None
        self._process: Process | None = None
        self._stdout_stream: TextReceiveStream | None = None
        self._stderr_stream: TextReceiveStream | None = None
        self._stdin_stream: TextSendStream | None = None
        self._task_group: TaskGroup | None = None
        self._request_counter = 0
        # Streaming mode: tikner's messages, read by one background task, so that
        # receive_messages can be left and called again (TiknerSDKClient)
        self._messages_in: MemoryObjectSendStream[dict[str, Any] | Exception] | None = (
            None
        )
        self._messages_out: (
            MemoryObjectReceiveStream[dict[str, Any] | Exception] | None
        ) = None
        self._stderr_lines: list[str] = []

    def _find_cli(self) -> str:
        """Find Tikner Code CLI binary."""
        if cli := shutil.which("tikner"):
            return cli

        locations = [
            Path.home() / ".npm-global/bin/tikner",
            Path("/usr/local/bin/tikner"),
            Path.home() / ".local/bin/tikner",
            Path.home() / "node_modules/.bin/tikner",
            Path.home() / ".yarn/bin/tikner",
        ]

        for path in locations:
            if path.exists() and path.is_file():
                return str(path)

        node_installed = shutil.which("node") is not None

        if not node_installed:
            error_msg = "Tikner Code requires Node.js, which is not installed.\n\n"
            error_msg += "Install Node.js from: https://nodejs.org/\n"
            error_msg += "\nAfter installing Node.js, install Tikner Code:\n"
            error_msg += "  npm install -g @thinking-agents-lab-ai/tikner-code@beta"
            raise CLINotFoundError(error_msg)

        raise CLINotFoundError(
            "Tikner Code not found. Install with:\n"
            "  npm install -g @thinking-agents-lab-ai/tikner-code@beta\n"
            "\nIf already installed locally, try:\n"
            '  export PATH="$HOME/node_modules/.bin:$PATH"\n'
            "\nOr specify the path when creating transport:\n"
            "  SubprocessCLITransport(..., cli_path='/path/to/tikner')"
        )

    def _build_command(self) -> list[str]:
        """Build CLI command with arguments."""
        cmd = [self._cli_path, "--output-format", "stream-json", "--verbose"]

        if self._options.system_prompt:
            cmd.extend(["--system-prompt", self._options.system_prompt])

        if self._options.append_system_prompt:
            cmd.extend(["--append-system-prompt", self._options.append_system_prompt])

        if self._options.allowed_tools:
            cmd.extend(["--allowedTools", ",".join(self._options.allowed_tools)])

        if self._options.max_turns:
            cmd.extend(["--max-turns", str(self._options.max_turns)])

        if self._options.disallowed_tools:
            cmd.extend(["--disallowedTools", ",".join(self._options.disallowed_tools)])

        if self._options.model:
            cmd.extend(["--model", self._options.model])

        if self._options.permission_prompt_tool_name:
            cmd.extend(
                ["--permission-prompt-tool", self._options.permission_prompt_tool_name]
            )

        if self._options.permission_mode:
            cmd.extend(["--permission-mode", self._options.permission_mode])

        if self._options.continue_conversation:
            cmd.append("--continue")

        if self._options.resume:
            cmd.extend(["--resume", self._options.resume])

        if self._options.mcp_servers:
            cmd.extend(
                ["--mcp-config", json.dumps({"mcpServers": self._options.mcp_servers})]
            )

        if self._is_streaming:
            # The messages are read on stdin, one JSON object a line
            cmd.extend(["--input-format", "stream-json"])
        else:
            cmd.extend(["--print", str(self._prompt)])
        return cmd

    async def connect(self) -> None:
        """Start subprocess."""
        if self._process:
            return

        cmd = self._build_command()
        try:
            self._process = await anyio.open_process(
                cmd,
                stdin=PIPE if self._is_streaming else None,
                stdout=PIPE,
                stderr=PIPE,
                cwd=self._cwd,
                env={**os.environ, "TIKNER_CODE_ENTRYPOINT": "sdk-py"},
            )

            if self._process.stdout:
                self._stdout_stream = TextReceiveStream(self._process.stdout)
            if self._process.stderr:
                self._stderr_stream = TextReceiveStream(self._process.stderr)

            if self._is_streaming and self._process.stdin:
                self._stdin_stream = TextSendStream(self._process.stdin)
                # Send the prompt's messages in the background
                self._task_group = anyio.create_task_group()
                await self._task_group.__aenter__()
                self._task_group.start_soon(self._stream_to_stdin)
                self._messages_in, self._messages_out = (
                    anyio.create_memory_object_stream[dict[str, Any] | Exception](
                        max_buffer_size=float("inf")
                    )
                )
                self._task_group.start_soon(self._read_stdout)
                self._task_group.start_soon(self._read_stderr)

        except FileNotFoundError as e:
            raise CLINotFoundError(f"Tikner Code not found at: {self._cli_path}") from e
        except Exception as e:
            raise CLIConnectionError(f"Failed to start Tikner Code: {e}") from e

    async def _stream_to_stdin(self) -> None:
        """Send the prompt's messages to tikner's stdin; close it after them
        when asked (query())."""
        if not isinstance(self._prompt, AsyncIterable):
            return
        try:
            async for message in self._prompt:
                await self._write(message)
            if self._close_stdin_after_prompt and self._stdin_stream:
                await self._stdin_stream.aclose()
                self._stdin_stream = None
        except (anyio.ClosedResourceError, anyio.BrokenResourceError):
            pass

    async def _read_stdout(self) -> None:
        """Streaming mode: read tikner's messages into the queue, then the error
        the process ended with, if any."""
        assert self._messages_in is not None
        async with self._messages_in:
            try:
                async for data in self._read_lines():
                    await self._messages_in.send(data)
            except SDKJSONDecodeError as e:
                await self._messages_in.send(e)
                return
            if self._process:
                await self._process.wait()
                error = self._process_error()
                if error:
                    await self._messages_in.send(error)

    async def _read_stderr(self) -> None:
        """Read stderr in the background, for the error message."""
        if self._stderr_stream:
            with contextlib.suppress(anyio.ClosedResourceError):
                async for line in self._stderr_stream:
                    self._stderr_lines.append(line.strip())

    async def _read_lines(self) -> AsyncIterator[dict[str, Any]]:
        """tikner's JSON messages, from stdout. A chunk read from stdout is not a
        line: a message can arrive in several chunks, or several in one. Keep the
        text in a buffer and read a message only when its line is complete."""
        if not self._stdout_stream:
            return
        buffer = ""
        with contextlib.suppress(anyio.ClosedResourceError):
            async for chunk in self._stdout_stream:
                buffer += chunk
                while "\n" in buffer:
                    line, buffer = buffer.split("\n", 1)
                    data = self._parse_line(line)
                    if data is not None:
                        yield data
        # The last line, when stdout ends without a newline
        data = self._parse_line(buffer)
        if data is not None:
            yield data

    def _process_error(self) -> ProcessError | None:
        """The error of a process that failed, told on stderr."""
        if not self._process or self._process.returncode in (None, 0):
            return None
        stderr_output = "\n".join(self._stderr_lines)
        if stderr_output and "error" in stderr_output.lower():
            return ProcessError(
                "CLI process failed",
                exit_code=self._process.returncode,
                stderr=stderr_output,
            )
        return None

    async def _write(self, data: dict[str, Any]) -> None:
        """Write one JSON line to tikner's stdin."""
        if not self._stdin_stream:
            raise CLIConnectionError("Not connected in streaming mode")
        await self._stdin_stream.send(json.dumps(data) + "\n")

    async def disconnect(self) -> None:
        """Terminate subprocess."""
        if self._task_group:
            self._task_group.cancel_scope.cancel()
            await self._task_group.__aexit__(None, None, None)
            self._task_group = None

        if self._messages_out is not None:
            self._messages_out.close()
            self._messages_in = None
            self._messages_out = None

        if self._stdin_stream:
            with contextlib.suppress(
                anyio.ClosedResourceError, anyio.BrokenResourceError
            ):
                await self._stdin_stream.aclose()
            self._stdin_stream = None

        if not self._process:
            return

        if self._process.returncode is None:
            try:
                self._process.terminate()
                with anyio.fail_after(5.0):
                    await self._process.wait()
            except TimeoutError:
                self._process.kill()
                await self._process.wait()
            except ProcessLookupError:
                pass

        self._process = None
        self._stdout_stream = None
        self._stderr_stream = None

    async def send_request(self, messages: list[Any], options: dict[str, Any]) -> None:
        """Send messages to tikner (streaming mode only)."""
        if not self._is_streaming:
            raise CLIConnectionError("send_request needs streaming mode")
        for message in messages:
            await self._write(message)

    async def interrupt(self) -> None:
        """Stop the message in progress (streaming mode only). tikner ends it
        with a result whose tikner.status is "interrupted", and goes on."""
        if not self._is_streaming:
            raise CLIConnectionError("interrupt needs streaming mode")
        self._request_counter += 1
        await self._write(
            {
                "type": "control_request",
                "request_id": f"req_{self._request_counter}",
                "request": {"subtype": "interrupt"},
            }
        )

    async def receive_messages(self) -> AsyncIterator[dict[str, Any]]:
        """Receive messages from CLI."""
        if not self._process or not self._stdout_stream:
            raise CLIConnectionError("Not connected")

        if self._messages_out is not None:
            # Streaming mode: the background reader's queue. Leaving this loop
            # (after a result) and calling it again goes on where it stopped.
            async for item in self._messages_out:
                if isinstance(item, Exception):
                    raise item
                yield item
            return

        # An error is raised after the task group, so that the caller gets it
        # as it is (not inside an ExceptionGroup)
        decode_error: SDKJSONDecodeError | None = None
        async with anyio.create_task_group() as tg:
            tg.start_soon(self._read_stderr)
            try:
                async for data in self._read_lines():
                    yield data
            except SDKJSONDecodeError as e:
                decode_error = e
            finally:
                tg.cancel_scope.cancel()

        if decode_error is not None:
            raise decode_error

        await self._process.wait()
        error = self._process_error()
        if error:
            raise error

    @staticmethod
    def _parse_line(line: str) -> dict[str, Any] | None:
        """One complete line of stdout: its JSON message, or None for an empty
        line or text that is not JSON."""
        line_str = line.strip()
        if not line_str:
            return None
        try:
            data: dict[str, Any] = json.loads(line_str)
            return data
        except json.JSONDecodeError as e:
            if line_str.startswith("{") or line_str.startswith("["):
                raise SDKJSONDecodeError(line_str, e) from e
            return None

    def is_connected(self) -> bool:
        """Check if subprocess is running."""
        return self._process is not None and self._process.returncode is None
