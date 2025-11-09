from redis.asyncio import Redis

from settings import settings


class RedisClient:
    def __init__(self):
        self.client = Redis.from_url(settings.REDIS_URL)

    async def hset(self, key: str, mapping: dict) -> None:
        await self.client.hset(key, mapping=mapping)

    async def hgetall(self, key: str) -> dict | None:
        value: dict[bytes, bytes] | None = await self.client.hgetall(key)
        if not value:
            return None
        return {k.decode("utf-8"): v.decode("utf-8") for k, v in value.items()}


redis_client = RedisClient()
