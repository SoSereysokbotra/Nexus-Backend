from __future__ import annotations

from collections.abc import Iterable


class MemoryObjectStore:
    """An in-memory ObjectStore (ingestion.objectstore) for unit tests."""

    def __init__(self, bucket: str = "bronze") -> None:
        self.bucket = bucket
        self.objects: dict[str, bytes] = {}
        self.fail_on_copy: str | None = None  # raise when copying to a key containing this

    def put(self, key: str, data: bytes) -> None:
        self.objects[key] = bytes(data)

    def get(self, key: str) -> bytes:
        return self.objects[key]

    def copy(self, source_key: str, target_key: str) -> None:
        if self.fail_on_copy and self.fail_on_copy in target_key:
            raise ConnectionError(f"injected failure copying to {target_key}")
        self.objects[target_key] = self.objects[source_key]

    def list(self, prefix: str) -> list[str]:
        return sorted(key for key in self.objects if key.startswith(prefix))

    def delete(self, keys: Iterable[str]) -> None:
        for key in list(keys):
            self.objects.pop(key, None)
