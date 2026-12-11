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

Run this from the repository checkout. The `flowvane` distribution includes APCore Core and the MCP, A2A, and CLI adapters from APCore Kit.

Use `flowvane` in Python, for example `from flowvane.app import create_app`.

## Upgrading from APFlow

Create a new virtual environment, install FlowVane there with
`python -m pip install flowvane`, and use the `flowvane` command. Keep the legacy
`apflow` distribution in a separate environment.

Both [FlowVane 0.27.0](https://pypi.org/project/flowvane/0.27.0/) and
[APFlow 0.24.3](https://pypi.org/project/apflow/0.24.3/) install an `apflow`
command. In a shared environment, the last package installed overwrites that
command. Uninstalling the first package then removes it, even though the second
package is still installed. This happens in either installation order.

If the `apflow` command has already disappeared and you only need to restore
it, run the command below in the affected environment for the package that
is still installed. These examples reinstall the same version without
reinstalling its dependencies.

| Package still installed | Command |
| --- | --- |
| FlowVane 0.27.0 | `python -m pip install --force-reinstall --no-deps flowvane==0.27.0` |
| APFlow 0.24.3 | `python -m pip install --force-reinstall --no-deps apflow==0.24.3` |

When upgrading Python code, change submodule imports such as `apflow.app` to
`flowvane.app`. FlowVane still supports top-level imports such as
`from apflow import TaskManager`.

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
