# Sharded key-value store

A key-value store that spreads its keys over three nodes and keeps two copies of
each one. It shows what still works, and what is refused, when a node dies.

Work in progress.

## Build and test

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
.venv/bin/pytest
```
