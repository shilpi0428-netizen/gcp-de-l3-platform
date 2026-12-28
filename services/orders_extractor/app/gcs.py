"""Storage abstraction: GCS in production, local filesystem for tests."""

from __future__ import annotations

import json
import os
import time
from dataclasses import dataclass
from typing import Callable
from typing import Protocol


class ObjectStore(Protocol):
    def read_json(self, key: str) -> dict | None: ...
    def write_json(self, key: str, payload: dict) -> None: ...
    def exists(self, key: str) -> bool: ...
    def list_prefix(self, prefix: str) -> list[str]: ...
    def delete(self, key: str) -> None: ...


class GcsObjectStore:
    def __init__(self, project_id: str, bucket_name: str):
        from google.cloud import storage

        self._client = storage.Client(project=project_id)
        self._bucket = self._client.bucket(bucket_name)

    def read_json(self, key: str) -> dict | None:
        blob = self._bucket.blob(key)
        if not blob.exists():
            return None
        return json.loads(blob.download_as_text())

    def write_json(self, key: str, payload: dict) -> None:
        self._bucket.blob(key).upload_from_string(json.dumps(payload, sort_keys=True))

    def exists(self, key: str) -> bool:
        return self._bucket.blob(key).exists()

    def list_prefix(self, prefix: str) -> list[str]:
        return [
            blob.name for blob in self._client.list_blobs(self._bucket, prefix=prefix)
        ]

    def delete(self, key: str) -> None:
        self._bucket.blob(key).delete()


@dataclass
class GcsTokenBucket:
    """Cross-process token bucket backed by a GCS object with CAS writes."""

    project_id: str
    bucket_name: str
    key: str
    rate: float
    capacity: float = 4.5
    clock: Callable[[], float] = time.time
    sleep: Callable[[float], None] = time.sleep

    def __post_init__(self) -> None:
        from google.cloud import storage

        self._client = storage.Client(project=self.project_id)
        self._bucket = self._client.bucket(self.bucket_name)
        self._blob = self._bucket.blob(
            f"rate-limit/orders-api-{self.key}.json"
        )

    def acquire(self) -> None:
        from google.api_core.exceptions import Conflict, NotFound, PreconditionFailed

        while True:
            generation = 0
            state = {"tokens": self.capacity, "last": self.clock()}
            try:
                self._blob.reload()
                generation = self._blob.generation
                state = json.loads(self._blob.download_as_text())
            except NotFound:
                pass

            now = self.clock()
            elapsed = max(0.0, now - float(state.get("last", now)))
            tokens = min(
                self.capacity,
                float(state.get("tokens", self.capacity)) + elapsed * self.rate,
            )
            if tokens >= 1.0:
                state = {"tokens": tokens - 1.0, "last": now}
                try:
                    self._blob.upload_from_string(
                        json.dumps(state, sort_keys=True),
                        if_generation_match=generation,
                    )
                    return
                except (Conflict, PreconditionFailed):
                    continue

            wait = (1.0 - tokens) / self.rate
            self.sleep(max(0.01, wait))


class LocalObjectStore:
    def __init__(self, root: str):
        self.root = root
        os.makedirs(root, exist_ok=True)

    def _path(self, key: str) -> str:
        return os.path.join(self.root, key)

    def read_json(self, key: str) -> dict | None:
        path = self._path(key)
        if not os.path.exists(path):
            return None
        with open(path, "r", encoding="utf-8") as fh:
            return json.load(fh)

    def write_json(self, key: str, payload: dict) -> None:
        path = self._path(key)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, sort_keys=True)
        os.replace(tmp, path)

    def exists(self, key: str) -> bool:
        return os.path.exists(self._path(key))

    def list_prefix(self, prefix: str) -> list[str]:
        base = self._path(prefix)
        if os.path.isfile(base):
            return [prefix]
        if not os.path.isdir(base):
            return []
        found = []
        for dirpath, _dirs, files in os.walk(base):
            for name in files:
                found.append(os.path.relpath(os.path.join(dirpath, name), self.root))
        return sorted(found)

    def delete(self, key: str) -> None:
        path = self._path(key)
        if os.path.exists(path):
            os.remove(path)
