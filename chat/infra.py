"""Tạo Redis client: Redis thật nếu có REDIS_URL, không thì fakeredis (in-process).

fakeredis chỉ chia sẻ được giữa các gateway chạy TRONG CÙNG 1 process (demo/bench).
Muốn chạy gateway ở nhiều process/máy thì cần Redis thật:
    docker run -p 6379:6379 redis:7
    set REDIS_URL=redis://localhost:6379/0
"""
import os

_fake_server = None


def make_redis(url: str | None = None):
    url = url or os.environ.get("REDIS_URL")
    if url:
        import redis.asyncio as aioredis
        return aioredis.from_url(url, decode_responses=True)

    import fakeredis
    global _fake_server
    if _fake_server is None:
        _fake_server = fakeredis.FakeServer()
    return fakeredis.FakeAsyncRedis(server=_fake_server, decode_responses=True)
