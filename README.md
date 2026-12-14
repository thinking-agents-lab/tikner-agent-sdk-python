# Tikner Agent SDK

Python SDK for Tikner Code: it runs the `tikner` command and gives you its messages.

## Install

The SDK needs Tikner Code itself, installed with npm:

```bash
npm install -g @thinking-agents-lab-ai/tikner-code@beta
```

Tikner 0.0.2 is in beta: without `@beta`, npm installs 0.0.1.

Then give Tikner your key, with `tikner login` or the `THINKING_AGENTS_LAB_API_KEY` environment variable.

## Use

```python
import anyio
from tikner_agent_sdk import query


async def main():
    async for message in query(prompt="an Azure storage account with private access, in westeurope"):
        print(message)


anyio.run(main)
```
