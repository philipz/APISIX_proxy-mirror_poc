"""Shared in-process Redis test double and Lua syntax validator for Redis Join Scaling tests."""

from fnmatch import fnmatch
from pathlib import Path
import shutil
import subprocess
import sys
import threading
from typing import Any

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
_DIFF_ENGINE_DIR = str(REPO_ROOT / "diff-engine")
if _DIFF_ENGINE_DIR not in sys.path:
    sys.path.insert(0, _DIFF_ENGINE_DIR)

from state_store import (  # noqa: E402
    CLAIM_EXPIRED_LUA,
    POP_PENDING_LUA,
    UPSERT_AND_PAIR_LUA,
)


def _assert_valid_lua_syntax(script: str) -> None:
    """Validate Lua source using tree-sitter-lua AST parsing (or luac -p fallback)."""
    try:
        import tree_sitter
        import tree_sitter_lua
    except ImportError:
        luac = shutil.which("luac")
        if luac is None:
            pytest.skip("Neither tree-sitter-lua nor luac is available for Lua syntax validation")
        proc = subprocess.run(
            [luac, "-p", "-"],
            input=script.encode("utf-8"),
            capture_output=True,
            check=False,
        )
        assert proc.returncode == 0, f"Lua syntax error: {proc.stderr.decode('utf-8', errors='replace')}"
        return

    language = tree_sitter.Language(tree_sitter_lua.language())
    parser = tree_sitter.Parser(language)
    tree = parser.parse(script.encode("utf-8"))
    assert not tree.root_node.has_error, f"Lua AST contains syntax errors:\n{tree.root_node.sexp()}"


class FakeRedis:
    """Thread-safe in-process Redis double supporting Hash/Set/List/ZSet/TTL/SCAN/Lua."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._data: dict[str, Any] = {}
        self._ttls: dict[str, int] = {}

    def hget(self, key: str, field: str) -> str | None:
        with self._lock:
            val = self._data.get(key)
            if not isinstance(val, dict):
                return None
            return val.get(field)

    def hset(
        self,
        key: str,
        field: str | None = None,
        value: Any = None,
        mapping: dict[str, Any] | None = None,
    ) -> int:
        with self._lock:
            bucket = self._data.setdefault(key, {})
            added = 0
            if field is not None:
                if field not in bucket:
                    added += 1
                bucket[field] = str(value)
            if mapping:
                for k, v in mapping.items():
                    if k not in bucket:
                        added += 1
                    bucket[k] = str(v)
            return added

    def hexists(self, key: str, field: str) -> int:
        with self._lock:
            val = self._data.get(key)
            return 1 if isinstance(val, dict) and field in val else 0

    def hgetall(self, key: str) -> dict[str, str]:
        with self._lock:
            val = self._data.get(key)
            return dict(val) if isinstance(val, dict) else {}

    def hincrby(self, key: str, field: str, amount: int = 1) -> int:
        with self._lock:
            bucket = self._data.setdefault(key, {})
            new_val = int(bucket.get(field, "0")) + int(amount)
            bucket[field] = str(new_val)
            return new_val

    def sadd(self, key: str, *values: str) -> int:
        with self._lock:
            bucket = self._data.setdefault(key, set())
            before = len(bucket)
            for v in values:
                bucket.add(str(v))
            return len(bucket) - before

    def srem(self, key: str, *values: str) -> int:
        with self._lock:
            bucket = self._data.get(key)
            if not isinstance(bucket, set):
                return 0
            removed = 0
            for v in values:
                if str(v) in bucket:
                    bucket.remove(str(v))
                    removed += 1
            return removed

    def scard(self, key: str) -> int:
        with self._lock:
            bucket = self._data.get(key)
            return len(bucket) if isinstance(bucket, set) else 0

    def smembers(self, key: str) -> set[str]:
        with self._lock:
            bucket = self._data.get(key)
            return set(bucket) if isinstance(bucket, set) else set()

    def zadd(self, key: str, mapping: dict[str, float], nx: bool = False) -> int:
        with self._lock:
            bucket = self._data.setdefault(key, {})
            added = 0
            for member, score in mapping.items():
                member_str = str(member)
                if member_str not in bucket:
                    bucket[member_str] = float(score)
                    added += 1
                elif not nx:
                    bucket[member_str] = float(score)
            return added

    def zrem(self, key: str, *members: str) -> int:
        with self._lock:
            bucket = self._data.get(key)
            if not isinstance(bucket, dict):
                return 0
            removed = 0
            for member in members:
                member_str = str(member)
                if member_str in bucket:
                    del bucket[member_str]
                    removed += 1
            return removed

    def zscore(self, key: str, member: str) -> float | None:
        with self._lock:
            bucket = self._data.get(key)
            if not isinstance(bucket, dict):
                return None
            return bucket.get(str(member))

    def zrangebyscore(
        self,
        key: str,
        min_score: float | str,
        max_score: float | str,
        start: int | None = None,
        num: int | None = None,
    ) -> list[str]:
        with self._lock:
            bucket = self._data.get(key)
            if not isinstance(bucket, dict):
                return []
            lo = float("-inf") if str(min_score) == "-inf" else float(min_score)
            hi = float("inf") if str(max_score) == "+inf" else float(max_score)
            matched = [
                (score, member)
                for member, score in bucket.items()
                if lo <= score <= hi
            ]
            matched.sort(key=lambda item: (item[0], item[1]))
            members = [member for _, member in matched]
            if start is not None and num is not None:
                if num <= 0:
                    return []
                return members[start : start + num]
            return members

    def zcard(self, key: str) -> int:
        with self._lock:
            bucket = self._data.get(key)
            return len(bucket) if isinstance(bucket, dict) else 0

    def rpush(self, key: str, *values: str) -> int:
        with self._lock:
            bucket = self._data.setdefault(key, [])
            for v in values:
                bucket.append(str(v))
            return len(bucket)

    @staticmethod
    def _normalize_slice_bounds(length: int, start: int, end: int) -> tuple[int, int] | None:
        """Normalize Redis inclusive list indices; return None when range is empty."""
        if start < 0:
            start = max(0, length + start)
        if end < 0:
            end = length + end
        if start > end or start >= length or end < 0:
            return None
        return start, end + 1

    def ltrim(self, key: str, start: int, end: int) -> bool:
        with self._lock:
            bucket = self._data.get(key)
            if not isinstance(bucket, list):
                return True
            bounds = self._normalize_slice_bounds(len(bucket), start, end)
            self._data[key] = [] if bounds is None else bucket[bounds[0] : bounds[1]]
            return True

    def lrange(self, key: str, start: int, end: int) -> list[str]:
        with self._lock:
            bucket = self._data.get(key)
            if not isinstance(bucket, list):
                return []
            bounds = self._normalize_slice_bounds(len(bucket), start, end)
            return [] if bounds is None else list(bucket[bounds[0] : bounds[1]])

    def expire(self, key: str, seconds: int) -> bool:
        with self._lock:
            if key not in self._data:
                return False
            self._ttls[key] = int(seconds)
            return True

    def ttl(self, key: str) -> int:
        with self._lock:
            if key not in self._data:
                return -2
            return self._ttls.get(key, -1)

    def delete(self, *keys: str) -> int:
        with self._lock:
            deleted = 0
            for key in keys:
                if key in self._data:
                    del self._data[key]
                    self._ttls.pop(key, None)
                    deleted += 1
            return deleted

    def scan_iter(self, match: str | None = None):
        with self._lock:
            keys = list(self._data.keys())
        for key in keys:
            if match is None or fnmatch(key, match):
                yield key

    def _execute_claim_expired(self, *, keys: list[str], args: list[Any]) -> list[str]:
        assert len(keys) == 1, "claim_expired Lua script must be single-key for Redis Cluster safety"
        deadlines_key = keys[0]
        now_val = float(args[0])
        limit = int(args[1]) if len(args) > 1 and args[1] is not None else 0

        with self._lock:
            if limit > 0:
                candidates = self.zrangebyscore(deadlines_key, "-inf", now_val, start=0, num=limit)
            else:
                candidates = self.zrangebyscore(deadlines_key, "-inf", now_val)
            claimed: list[str] = []
            for req_id in candidates:
                if self.zrem(deadlines_key, req_id) == 1:
                    claimed.append(req_id)
            return claimed

    def _execute_pop_pending(
        self, *, keys: list[str], args: list[Any] | None = None
    ) -> list[str] | None:
        del args
        assert len(keys) == 1, "pop_pending Lua script must be single-key for Redis Cluster safety"
        key = keys[0]
        with self._lock:
            data = self.hgetall(key)
            if not data:
                return None
            self.delete(key)
            flat: list[str] = []
            for field, value in data.items():
                flat.append(field)
                flat.append(value)
            return flat

    def _execute_upsert_and_pair(self, *, keys: list[str], args: list[Any]) -> str | None:
        assert len(keys) == 1, "upsert_and_pair Lua script must be single-key for Redis Cluster safety"
        key = keys[0]
        role, opposite_role, traffic_type, payload, now_str, expire_str = [str(a) for a in args]
        expire_seconds = int(float(expire_str))

        with self._lock:
            opposite_payload = self.hget(key, opposite_role)
            if opposite_payload is not None:
                self.delete(key)
                return opposite_payload

            self.hset(key, role, payload)
            existing_type = self.hget(key, "traffic_type")
            if existing_type is None or traffic_type == "write":
                self.hset(key, "traffic_type", traffic_type)
            if self.hexists(key, "first_seen") == 0:
                self.hset(key, "first_seen", now_str)
            if expire_seconds > 0:
                self.expire(key, expire_seconds)
            return None

    def register_script(self, script: str):
        """Return a callable that faithfully executes known single-key Lua scripts atomically."""
        _assert_valid_lua_syntax(script)
        dispatch = {
            UPSERT_AND_PAIR_LUA: self._execute_upsert_and_pair,
            CLAIM_EXPIRED_LUA: self._execute_claim_expired,
            POP_PENDING_LUA: self._execute_pop_pending,
        }
        handler = dispatch.get(script.strip())
        if handler is None:
            raise ValueError("Unsupported Lua script registered with FakeRedis")
        return handler
