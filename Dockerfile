FROM python:3.14.10-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1
# Listen on every interface, or the other containers can't reach this one.
ENV HOST=0.0.0.0

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY config.py keys.py node.py replication.py router.py sharding.py store.py ./

# A new volume copies the owner of the directory it is mounted on, so /data has
# to exist and belong to the user the node runs as.
RUN useradd --system kv && mkdir /data && chown kv /data
USER kv
