"""Accès Python (hors Spark) au Data Lake MinIO via l'API S3 de PyArrow."""
import json

import pyarrow as pa
import pyarrow.dataset as ds
import pyarrow.fs as pafs
import pyarrow.parquet as pq

from . import config as c


def filesystem() -> pafs.S3FileSystem:
    scheme, host = c.S3_ENDPOINT.split("://")
    return pafs.S3FileSystem(
        access_key=c.S3_KEY, secret_key=c.S3_SECRET, endpoint_override=host,
        scheme=scheme, region="us-east-1", allow_bucket_creation=True,
        connect_timeout=5, request_timeout=30,
    )


def path(key: str) -> str:
    return f"{c.BUCKET}/{key}"


def exists(fs, key: str) -> bool:
    return fs.get_file_info(path(key)).type != pafs.FileType.NotFound


def write_parquet(fs, key: str, df) -> None:
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), path(key),
                   filesystem=fs, compression="snappy", coerce_timestamps="us")


def read_parquet(fs, key: str, columns=None, filter=None):
    data = ds.dataset(path(key), filesystem=fs, format="parquet", partitioning="hive",
                      exclude_invalid_files=False)
    return data.to_table(columns=columns, filter=filter).to_pandas()


def write_bytes(fs, key: str, payload: bytes) -> None:
    with fs.open_output_stream(path(key)) as f:
        f.write(payload)


def read_bytes(fs, key: str) -> bytes:
    with fs.open_input_stream(path(key)) as f:
        return f.read()


def write_json(fs, key: str, obj) -> None:
    write_bytes(fs, key, json.dumps(obj, indent=2, ensure_ascii=False, default=str).encode())


def read_json(fs, key: str):
    return json.loads(read_bytes(fs, key))
