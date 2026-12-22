"""Create a Redis client: real Redis if REDIS_URL is set, otherwise fakeredis (in-process).

fakeredis can only be shared by gateways running IN THE SAME process (demo/bench).
To run gateways in multiple processes/machines you need a real Redis:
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
