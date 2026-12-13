# Both stages use the same slim base image, pinned by digest. Dependabot's
# docker ecosystem keeps the digest current.
FROM python:3.11-slim-bookworm@sha256:ef56ae98435cc40d8a27020b0b32a9941515acd5840f0fba34858bb34dd362d1 AS builder

RUN mkdir -p /app/ && python3 -m venv /app/.venv
COPY requirements.txt /app/
# requirements.txt pins every dependency with hashes (generated from
# requirements.in by pip-compile --generate-hashes). Only wheels are
# installed, so the builder needs no compilers.
RUN /app/.venv/bin/pip install --no-cache-dir --require-hashes --only-binary=:all: -r /app/requirements.txt

FROM python:3.11-slim-bookworm@sha256:ef56ae98435cc40d8a27020b0b32a9941515acd5840f0fba34858bb34dd362d1 AS runtime-image
ENV PYTHONUNBUFFERED=1
RUN apt-get update && apt-get -y upgrade && apt-get -y clean && rm -rf /var/lib/apt/lists/*
RUN useradd --create-home --shell /bin/sh  --uid 8000 opencost
COPY --from=builder /app /app 
COPY src/opencost_parquet_exporter.py /app/opencost_parquet_exporter.py
COPY src/data_types.json /app/data_types.json
COPY src/rename_cols.json /app/rename_cols.json
COPY src/ignore_alloc_keys.json /app/ignore_alloc_keys.json
COPY src/storage_factory.py /app/storage_factory.py
COPY src/storage /app/storage
RUN chmod 755 /app/opencost_parquet_exporter.py && chown -R opencost /app/  
USER opencost
ENV PATH="/app/.venv/bin:$PATH"
ENTRYPOINT ["/app/.venv/bin/python3", "/app/opencost_parquet_exporter.py"]
