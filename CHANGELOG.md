# Changelog

## 0.0.2

- The package installs: its code is in `src/tikner_agent_sdk`, the name `pyproject.toml` builds
- `query()` reads a JSON message only when its line is complete, so a message that arrives in several pieces no longer fails
- `TiknerSDKClient` works with tikner's `--input-format stream-json`: `send_message`, `interrupt()`, and it is exported
- `PermissionMode` has tikner's six modes: `acceptEdits`, `auto` and `bypassPermissions` write the files
- `publish.yml`: with Test PyPI checked, nothing is published on PyPI

## 0.0.1

- First version
