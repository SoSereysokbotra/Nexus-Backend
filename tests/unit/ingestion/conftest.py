from __future__ import annotations

import pytest
from memory_store import MemoryObjectStore


@pytest.fixture
def object_store() -> MemoryObjectStore:
    return MemoryObjectStore()
