"""Async Redis connection pool and Lua script registry (SCRIPT LOAD + EVALSHA)."""

from __future__ import annotations

from collections.abc import Awaitable
from pathlib import Path
from typing import Any, cast

from redis.asyncio import ConnectionPool, Redis
from redis.exceptions import NoScriptError

LUA_DIR = Path(__file__).resolve().parent.parent / "lua"


def create_redis_pool(
    redis_url: str,
    *,
    max_connections: int = 200,
    socket_timeout: float = 2.0,
    socket_connect_timeout: float = 2.0,
) -> ConnectionPool:
    """Create an async Redis connection pool."""
    return ConnectionPool.from_url(
        redis_url,
        max_connections=max_connections,
        socket_timeout=socket_timeout,
        socket_connect_timeout=socket_connect_timeout,
        decode_responses=True,
    )


def create_redis_client(pool: ConnectionPool) -> Redis:
    """Create a Redis client bound to the shared connection pool."""
    return Redis(connection_pool=pool)


class LuaScriptRegistry:
    """Loads `.lua` scripts on startup via SCRIPT LOAD and executes them via EVALSHA."""

    def __init__(self, redis: Redis, lua_dir: Path = LUA_DIR) -> None:
        self._redis = redis
        self._lua_dir = lua_dir
        self._scripts: dict[str, str] = {}
        self._shas: dict[str, str] = {}

    @property
    def loaded_scripts(self) -> dict[str, str]:
        """Return mapping of script stem name -> SHA1 digest."""
        return dict(self._shas)

    async def load_all(self) -> dict[str, str]:
        """Load every `.lua` file from the lua directory into Redis via SCRIPT LOAD."""
        self._scripts.clear()
        self._shas.clear()
        if not self._lua_dir.exists():
            return {}
        for path in sorted(self._lua_dir.glob("*.lua")):
            name = path.stem
            source = path.read_text(encoding="utf-8")
            sha = str(await self._redis.script_load(source))
            self._scripts[name] = source
            self._shas[name] = sha
        return dict(self._shas)

    async def evalsha(
        self,
        name: str,
        keys: list[str] | tuple[str, ...] = (),
        args: list[str | int | float] | tuple[str | int | float, ...] = (),
    ) -> Any:
        """Execute a registered script via EVALSHA, reloading automatically on NOSCRIPT."""
        if name not in self._scripts:
            raise KeyError(f"Lua script '{name}' is not registered")
        sha = self._shas.get(name)
        if sha is None:
            sha = str(await self._redis.script_load(self._scripts[name]))
            self._shas[name] = sha

        num_keys = len(keys)
        str_args = [str(a) for a in args]
        try:
            res = cast(
                Awaitable[Any], self._redis.evalsha(sha, num_keys, *keys, *str_args)
            )
            return await res
        except NoScriptError:
            sha = str(await self._redis.script_load(self._scripts[name]))
            self._shas[name] = sha
            res = cast(
                Awaitable[Any], self._redis.evalsha(sha, num_keys, *keys, *str_args)
            )
            return await res
