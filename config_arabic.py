"""
config_arabic.py — compatibility shim for Arabic plugins.
All Plugins/ and helpers/ files import from this module instead of 'config'.

Client is dynamically resolved via __getattr__ so it always returns
the real wbb app instance (which is injected into arabic_config after
wbb/__init__.py finishes).
"""
import wbb.arabic_config as _ac

# Static exports — safe to bind at import time
r = _ac.r
ar = _ac.ar
DEV_ID = _ac.DEV_ID
DEV_ID_INT = _ac.DEV_ID_INT
botkey = _ac.botkey
botname = _ac.botname
cached_smembers = _ac.cached_smembers
cache_invalidate = _ac.cache_invalidate
cache_invalidate_prefix = _ac.cache_invalidate_prefix
safe_get = _ac.safe_get
safe_set = _ac.safe_set
safe_delete = _ac.safe_delete


def __getattr__(name: str):
    """Dynamic lookup — used for 'Client' which is injected after startup."""
    return getattr(_ac, name)
