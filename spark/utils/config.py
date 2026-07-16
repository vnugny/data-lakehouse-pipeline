"""Lakehouse storage layout.

Paths derive from a single root so the same jobs run against local disk (tests,
CI, offline) or S3/MinIO (the Docker stack) with no code change:

    LAKEHOUSE_ROOT=s3a://lakehouse         # the docker-compose stack (default)
    LAKEHOUSE_ROOT=/tmp/lakehouse          # local run / CI

Layers live under one root as prefixes (bronze/ silver/ gold), so only one
bucket needs to exist.
"""
import os


def lakehouse_root() -> str:
    return os.environ.get("LAKEHOUSE_ROOT", "s3a://lakehouse").rstrip("/")


def bronze_path() -> str:
    return f"{lakehouse_root()}/bronze/nyc_taxi/yellow"


def silver_path() -> str:
    return f"{lakehouse_root()}/silver/nyc_taxi/yellow"


def gold_path() -> str:
    return f"{lakehouse_root()}/gold/nyc_taxi"
