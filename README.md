# Sharded key-value store

A key-value store that spreads its keys over three nodes and keeps two copies of
each one. It shows what still works, and what is refused, when a node dies.

Work in progress.

## Run

```bash
docker compose up --build          # the router answers on 127.0.0.1:8010
KV_PORT=9000 docker compose up     # or on a port you choose
curl -X PUT 127.0.0.1:8010/kv/caf%C3%A9 -H 'content-type: application/json' -d '{"value": "open"}'
```

**Not run yet:** the containers were never started, because Docker wasn't available
to the account this was built with. `docker compose config` accepts the file.

## Build and test

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements-dev.txt
.venv/bin/pytest
```
