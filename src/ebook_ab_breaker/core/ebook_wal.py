"""SQLite WAL helpers, atomic JSON storage, canonical hashing, and read-only path fallback."""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import tempfile
import uuid
from dataclasses import asdict, dataclass, is_dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def utc_now_iso() -> str:
    """Return current UTC timestamp in ISO-8601 format with Z suffix."""
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _normalize_for_hash(obj: Any) -> Any:
    if is_dataclass(obj) and not isinstance(obj, type):
        return _normalize_for_hash(asdict(obj))
    if isinstance(obj, dict):
        return {str(k): _normalize_for_hash(v) for k, v in sorted(obj.items(), key=lambda item: str(item[0]))}
    if isinstance(obj, (list, tuple)):
        return [_normalize_for_hash(item) for item in obj]
    if isinstance(obj, float):
        if obj == 0.0:
            return 0.0
        return round(obj, 12)
    if isinstance(obj, Path):
        return str(obj)
    return obj


def canonical_config_hash(payload: Any) -> str:
    """Compute a deterministic SHA-256 hex digest for experiment config and breaker state."""
    normalized = _normalize_for_hash(payload)
    encoded = json.dumps(normalized, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()


@dataclass(frozen=True)
class CacheInvalidationKey:
    """Composite cache key coupling catalog_version and config_hash."""

    catalog_version: int
    config_hash: str

    def token(self) -> str:
        """Return compact human-readable invalidation token."""
        return f"v{self.catalog_version}:{self.config_hash[:16]}"

    def matches(self, other: "CacheInvalidationKey | None") -> bool:
        """Return True only when both catalog_version and config_hash match exactly."""
        if other is None:
            return False
        return self.catalog_version == other.catalog_version and self.config_hash == other.config_hash


def _is_dir_writable(candidate: Path) -> bool:
    """Probe whether candidate directory can be created and written to."""
    try:
        candidate.mkdir(parents=True, exist_ok=True)
        probe = candidate / f".write_probe_{os.getpid()}_{uuid.uuid4().hex[:8]}"
        with probe.open("w", encoding="utf-8") as handle:
            handle.write("ok")
        probe.unlink(missing_ok=True)
        return True
    except OSError:
        return False


def resolve_writable_dir(preferred_dir: str | Path | None = None, app_subdir: str = "ebook_ab_breaker_state") -> Path:
    """Resolve a writable state directory, falling back to tempdir when workspace is read-only."""
    env_dir = os.environ.get("EBOOK_AB_STATE_DIR")
    candidates: list[Path] = []
    if preferred_dir is not None:
        candidates.append(Path(preferred_dir))
    if env_dir:
        candidates.append(Path(env_dir))
    candidates.append(Path(tempfile.gettempdir()) / app_subdir)

    for candidate in candidates:
        if _is_dir_writable(candidate):
            return candidate

    fallback = Path(tempfile.mkdtemp(prefix=f"{app_subdir}_"))
    return fallback


def _to_json_ready(obj: Any) -> Any:
    if is_dataclass(obj) and not isinstance(obj, type):
        return _to_json_ready(asdict(obj))
    if isinstance(obj, dict):
        return {str(k): _to_json_ready(v) for k, v in obj.items()}
    if isinstance(obj, (list, tuple)):
        return [_to_json_ready(item) for item in obj]
    if isinstance(obj, Path):
        return str(obj)
    return obj


def atomic_write_json(target_path: str | Path, payload: Any, allow_fallback: bool = True) -> Path:
    """Write JSON payload atomically via temp file + fsync + os.replace."""
    dest = Path(target_path)
    parent = dest.parent
    if not _is_dir_writable(parent):
        if not allow_fallback:
            raise PermissionError(f"Target directory is not writable: {parent}")
        fallback_dir = resolve_writable_dir(None)
        dest = fallback_dir / dest.name
        parent = dest.parent

    serializable = _to_json_ready(payload)
    raw = json.dumps(serializable, ensure_ascii=False, indent=2, sort_keys=True) + "\n"
    tmp_path = parent / f".{dest.name}.{os.getpid()}.{uuid.uuid4().hex[:8]}.tmp"
    try:
        with tmp_path.open("w", encoding="utf-8") as handle:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_path, dest)
    except Exception:
        tmp_path.unlink(missing_ok=True)
        raise
    return dest


def read_json_safe(source_path: str | Path, default: Any = None) -> Any:
    """Read JSON from disk, returning default if file does not exist."""
    path = Path(source_path)
    if not path.exists():
        return default
    with path.open("r", encoding="utf-8") as handle:
        return json.load(handle)


def open_wal_connection(db_path: str | Path, allow_fallback: bool = True) -> tuple[sqlite3.Connection, Path]:
    """Open SQLite connection configured with WAL mode, falling back if directory is read-only."""
    target = Path(db_path)
    if not _is_dir_writable(target.parent):
        if not allow_fallback:
            raise PermissionError(f"SQLite parent directory is not writable: {target.parent}")
        writable_dir = resolve_writable_dir(None)
        target = writable_dir / target.name

    conn = sqlite3.connect(str(target), timeout=10.0, isolation_level=None, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("PRAGMA journal_mode=WAL;")
    except sqlite3.OperationalError:
        conn.execute("PRAGMA journal_mode=DELETE;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA foreign_keys=ON;")
    conn.execute("PRAGMA busy_timeout=5000;")
    return conn, target


class TransactionWalGuard:
    """Explicit IMMEDIATE transaction context manager for SQLite WAL safety."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self._conn = conn

    def __enter__(self) -> sqlite3.Connection:
        self._conn.execute("BEGIN IMMEDIATE;")
        return self._conn

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        if exc_type is not None:
            self._conn.execute("ROLLBACK;")
        else:
            self._conn.execute("COMMIT;")
