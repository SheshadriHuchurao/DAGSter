---
title: dagster-docker
description: containerized op and asset execution with Docker
---

# dagster-docker

Containerized op and asset execution with docker.

**Official documentation:** https://docs.dagster.io/integrations/libraries/docker

## Installation

```bash
pip install dagster-docker
# or with uv:
uv add dagster-docker
```

## Discovery

After installing, list available components:

```bash
uv run dg list components --json
```

For full API reference, resource configuration options, and usage examples, see the [official dagster-docker documentation](https://docs.dagster.io/integrations/libraries/docker).
