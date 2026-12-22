"""Storage and idempotency abstractions supporting S3 (AWS/LocalStack) and local disk."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any, Protocol


class ObjectStore(Protocol):
    """Minimal key-value object storage contract mirroring Amazon S3."""

    def exists(self, bucket: str, key: str) -> bool: ...

    def put_json(self, bucket: str, key: str, data: dict[str, Any]) -> None: ...


class S3ObjectStore:
    """Object store backed by an Amazon S3 (or LocalStack S3) boto3 client."""

    def __init__(self, s3_client: Any) -> None:
        self._s3 = s3_client

    def exists(self, bucket: str, key: str) -> bool:
        try:
            self._s3.head_object(Bucket=bucket, Key=key)
            return True
        except Exception as exc:
            error_code = ""
            response = getattr(exc, "response", None)
            if isinstance(response, dict):
                error_code = str(response.get("Error", {}).get("Code", ""))
            if error_code in ("404", "NoSuchKey", "NotFound"):
                return False
            raise

    def put_json(self, bucket: str, key: str, data: dict[str, Any]) -> None:
        self._s3.put_object(
            Bucket=bucket,
            Key=key,
            Body=json.dumps(data, indent=2).encode("utf-8"),
            ContentType="application/json",
        )


class LocalFileObjectStore:
    """Filesystem-backed S3 mirror used for zero-cost offline simulation and tests."""

    def __init__(self, root_dir: Path | str) -> None:
        self.root_dir = Path(root_dir)

    def _path(self, bucket: str, key: str) -> Path:
        return self.root_dir / bucket / key

    def exists(self, bucket: str, key: str) -> bool:
        return self._path(bucket, key).is_file()

    def put_json(self, bucket: str, key: str, data: dict[str, Any]) -> None:
        target = self._path(bucket, key)
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(json.dumps(data, indent=2), encoding="utf-8")


class InMemoryObjectStore:
    """In-memory object store ideal for fast unit tests."""

    def __init__(self) -> None:
        self.objects: dict[tuple[str, str], dict[str, Any]] = {}

    def exists(self, bucket: str, key: str) -> bool:
        return (bucket, key) in self.objects

    def put_json(self, bucket: str, key: str, data: dict[str, Any]) -> None:
        self.objects[(bucket, key)] = data
