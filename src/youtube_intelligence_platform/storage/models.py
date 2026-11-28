
from dataclasses import dataclass


@dataclass(frozen=True)
class BronzeWriteResult:
    batch_id: str
    storage_backend: str
    storage_key: str
    record_count: int
    checksum_sha256: str
