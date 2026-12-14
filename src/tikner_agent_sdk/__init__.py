"""Tikner SDK for Python."""

from ._errors import (
    CLIConnectionError,
    CLIJSONDecodeError,
    CLINotFoundError,
    ProcessError,
    TiknerSDKError,
)
from .client import TiknerSDKClient
from .query import query
from .types import (
    AssistantMessage,
    ContentBlock,
    McpServerConfig,
    Message,
    PermissionMode,
    ResultMessage,
    SystemMessage,
    TextBlock,
    TiknerCodeOptions,
    ToolResultBlock,
    ToolUseBlock,
    UserMessage,
)

__version__ = "0.0.2"

__all__ = [
    # Main function and client
    "query",
    "TiknerSDKClient",
    # Types
    "PermissionMode",
    "McpServerConfig",
    "UserMessage",
    "AssistantMessage",
    "SystemMessage",
    "ResultMessage",
    "Message",
    "TiknerCodeOptions",
    "TextBlock",
    "ToolUseBlock",
    "ToolResultBlock",
    "ContentBlock",
    # Errors
    "TiknerSDKError",
    "CLIConnectionError",
    "CLINotFoundError",
    "ProcessError",
    "CLIJSONDecodeError",
]
