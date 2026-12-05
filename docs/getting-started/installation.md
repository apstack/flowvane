---
description: Installation guide for FlowVane, optional extras, development setup, and basic verification.
---

# Installation

## Requirements

- Python >= 3.11

## Install

```bash
python -m pip install .
```

Run this from the repository checkout. The `flowvane` distribution includes APCore Core and the MCP, A2A, and CLI adapters from APCore Surfaces. Use a fresh environment when upgrading from the legacy `apflow` distribution.

Use `flowvane` in Python, for example `from flowvane.app import create_app`. When upgrading Python code, change submodule imports to `flowvane.*`. Existing top-level imports such as `from apflow import TaskManager` and the `apflow` command remain available.

## Optional Extras

```bash
python -m pip install '.[postgres]'    # PostgreSQL for distributed deployment
python -m pip install '.[email]'       # SMTP email executor
python -m pip install '.[scheduling]'  # Cron-like task scheduling
python -m pip install '.[all]'         # All optional features
```

## Verify

```bash
flowvane --version
flowvane info
```

## Development Install

```bash
git clone https://github.com/apstack/flowvane.git
cd flowvane
pip install -e ".[dev]"
pytest tests/
```
