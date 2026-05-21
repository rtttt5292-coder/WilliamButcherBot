"""
arabic_config.py — Redis setup and shared globals for Arabic plugins.
Provides r, ar, DEV_ID, DEV_ID_INT, botkey, botname, cached_smembers,
cache_invalidate, cache_invalidate_prefix, safe_get, safe_set, safe_delete.

Client is injected by wbb/__init__.py after app is created:
    import wbb.arabic_config as _ac; _ac.Client = app
"""
import os
import time
import logging
import sqlite3

logger = logging.getLogger("arabic_config")

DEV_ID: str = os.environ.get("DEV_ID", "").strip()
DEV_ID_INT: int = int(DEV_ID) if DEV_ID and DEV_ID.isdigit() else 0
REDIS_URL: str = os.environ.get("REDIS_URL", "")


# ══════════════════════════════════════════════════════════════════════════
#  FallbackDB — SQLite fallback when Redis is unavailable
# ══════════════════════════════════════════════════════════════════════════

class FallbackDB:
    """Minimal Redis-API-compatible SQLite backend."""

    def __init__(self, path: str = "bot_arabic_fallback.db"):
        self._conn = sqlite3.connect(path, check_same_thread=False)
        self._conn.execute("CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT)")
        self._conn.execute("CREATE TABLE IF NOT EXISTS sets (k TEXT, v TEXT, PRIMARY KEY(k,v))")
        self._conn.execute("CREATE TABLE IF NOT EXISTS hashes (k TEXT, f TEXT, v TEXT, PRIMARY KEY(k,f))")
        self._conn.commit()
        logger.warning("Arabic plugins: Redis unavailable — using SQLite fallback")

    def get(self, key, default=None):
        row = self._conn.execute("SELECT v FROM kv WHERE k=?", (key,)).fetchone()
        return row[0] if row else default

    def set(self, key, value, ex=None, px=None, **kwargs):
        self._conn.execute("INSERT OR REPLACE INTO kv VALUES(?,?)", (key, str(value)))
        self._conn.commit()
        return True

    def delete(self, *keys):
        for k in keys:
            self._conn.execute("DELETE FROM kv WHERE k=?", (k,))
        self._conn.commit()
        return len(keys)

    def exists(self, *keys):
        return sum(1 for k in keys if self._conn.execute("SELECT 1 FROM kv WHERE k=?", (k,)).fetchone())

    def expire(self, key, seconds):
        return True

    def sadd(self, key, *values):
        for v in values:
            self._conn.execute("INSERT OR IGNORE INTO sets VALUES(?,?)", (key, str(v)))
        self._conn.commit()
        return len(values)

    def srem(self, key, *values):
        for v in values:
            self._conn.execute("DELETE FROM sets WHERE k=? AND v=?", (key, str(v)))
        self._conn.commit()
        return len(values)

    def smembers(self, key):
        return {row[0] for row in self._conn.execute("SELECT v FROM sets WHERE k=?", (key,)).fetchall()}

    def sismember(self, key, value):
        return bool(self._conn.execute("SELECT 1 FROM sets WHERE k=? AND v=?", (key, str(value))).fetchone())

    def smove(self, src, dst, value):
        self.srem(src, value)
        self.sadd(dst, value)
        return True

    def hset(self, name, key=None, value=None, mapping=None):
        if mapping:
            for k, v in mapping.items():
                self._conn.execute("INSERT OR REPLACE INTO hashes VALUES(?,?,?)", (name, str(k), str(v)))
        elif key is not None:
            self._conn.execute("INSERT OR REPLACE INTO hashes VALUES(?,?,?)", (name, str(key), str(value)))
        self._conn.commit()
        return True

    def hget(self, name, key):
        row = self._conn.execute("SELECT v FROM hashes WHERE k=? AND f=?", (name, str(key))).fetchone()
        return row[0] if row else None

    def hgetall(self, name):
        return {row[0]: row[1] for row in self._conn.execute("SELECT f, v FROM hashes WHERE k=?", (name,)).fetchall()}

    def hdel(self, name, *keys):
        for k in keys:
            self._conn.execute("DELETE FROM hashes WHERE k=? AND f=?", (name, str(k)))
        self._conn.commit()
        return len(keys)

    def ping(self):
        return True

    def pipeline(self):
        return _FakePipeline(self)


class _FakePipeline:
    def __init__(self, db: FallbackDB):
        self._db = db

    def get(self, k):      self._db.get(k);       return self
    def set(self, k, v, **kw): self._db.set(k, v, **kw); return self
    def delete(self, *k):  self._db.delete(*k);   return self
    def sadd(self, k, *v): self._db.sadd(k, *v);  return self
    def srem(self, k, *v): self._db.srem(k, *v);  return self
    def smembers(self, k): self._db.smembers(k);  return self
    def expire(self, k, s): return self
    def execute(self):     return []


# ══════════════════════════════════════════════════════════════════════════
#  Redis connections
# ══════════════════════════════════════════════════════════════════════════

def _connect_redis_sync():
    try:
        import redis as _redis
        if REDIS_URL:
            client = _redis.from_url(REDIS_URL, decode_responses=True, max_connections=20)
        else:
            client = _redis.Redis(host="localhost", port=6379, db=0, decode_responses=True, max_connections=20)
        client.ping()
        logger.info("Arabic plugins: Redis sync connected")
        return client
    except Exception as e:
        logger.warning("Arabic plugins: Redis unavailable (%s) — using SQLite", e)
        return FallbackDB()


def _connect_redis_async():
    try:
        import redis.asyncio as aioredis
        if REDIS_URL:
            return aioredis.from_url(REDIS_URL, decode_responses=True, max_connections=20)
        return aioredis.Redis(host="localhost", port=6379, db=0, decode_responses=True, max_connections=20)
    except Exception:
        return None


r = _connect_redis_sync()
ar = _connect_redis_async()


# ══════════════════════════════════════════════════════════════════════════
#  LRU cache helpers
# ══════════════════════════════════════════════════════════════════════════

_cache: dict = {}
_cache_order: list = []
_MAX_CACHE_SIZE = 10000
_STR_TTL = 180
_SET_TTL = 60


def _cache_cleanup():
    if len(_cache) < _MAX_CACHE_SIZE:
        return
    now = time.monotonic()
    expired = [k for k, (_, t, ttl) in _cache.items() if now - t > ttl]
    for k in expired:
        _cache.pop(k, None)
        try: _cache_order.remove(k)
        except ValueError: pass
    evict_count = max(0, len(_cache) - int(_MAX_CACHE_SIZE * 0.8))
    for k in _cache_order[:evict_count]:
        _cache.pop(k, None)
    del _cache_order[:evict_count]


def _cached_get(cache_key: str, redis_key: str, default: str, ttl: int = _STR_TTL) -> str:
    now = time.monotonic()
    entry = _cache.get(cache_key)
    if entry:
        value, ts, _ = entry
        if now - ts < ttl:
            return value
    try:
        value = r.get(redis_key) or default
    except Exception:
        value = default
    _cache_cleanup()
    _cache[cache_key] = (value, now, ttl)
    try: _cache_order.remove(cache_key)
    except ValueError: pass
    _cache_order.append(cache_key)
    return value


def _cached_smembers(cache_key: str, redis_key: str) -> frozenset:
    now = time.monotonic()
    entry = _cache.get(cache_key)
    if entry and now - entry[1] < _SET_TTL:
        return entry[0]
    try:
        value = frozenset(r.smembers(redis_key))
    except Exception:
        return frozenset()
    _cache_cleanup()
    _cache[cache_key] = (value, now, _SET_TTL)
    try: _cache_order.remove(cache_key)
    except ValueError: pass
    _cache_order.append(cache_key)
    return value


def cache_invalidate(cache_key: str):
    _cache.pop(cache_key, None)


def cache_invalidate_prefix(prefix: str):
    for k in list(_cache.keys()):
        if k.startswith(prefix):
            _cache.pop(k, None)


def botkey() -> str:
    return _cached_get("botkey", f"{DEV_ID}:botkey", "⚡")


def botname() -> str:
    return _cached_get("botname", f"{DEV_ID}:BotName", "بوتي")


def cached_smembers(redis_key: str) -> frozenset:
    return _cached_smembers(f"sm:{redis_key}", redis_key)


def safe_get(key: str, default=None):
    try:
        return r.get(key) or default
    except Exception:
        return default


def safe_set(key: str, value, **kwargs) -> bool:
    try:
        r.set(key, value, **kwargs)
        return True
    except Exception:
        return False


def safe_delete(*keys) -> bool:
    try:
        r.delete(*keys)
        return True
    except Exception:
        return False


# Injected by wbb/__init__.py after app is created
Client = None
