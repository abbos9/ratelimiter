from contextlib import asynccontextmanager
from ipaddress import ip_address

from anyio.functools import lru_cache
from time import time
import random
from typing import Annotated

from fastapi.params import Body
from redis.asyncio import Redis
from fastapi import FastAPI, HTTPException, status, Depends, Request

@lru_cache
def get_redis() -> Redis:
	return Redis(host = 'localhost', port = 6379, db = 0)

class RateLimiter:
	def __init__(self, redis: Redis):
		self.redis = redis

	async def is_limited(
			self,
			ip_address: str,
			endpoint: str,
			quota: int,
			window_seconds: int
	) -> bool:
		# our key to identify the key for cache
		key = f"rate_limiter:{endpoint}:{ip_address}"

		# to find the time from which we need to start removing old data etc.
		current_ms = time() * 1000
		window_start_ms = current_ms - window_seconds * 1000

		current_request = f"{current_ms}--{random.randint(0, 100_000)}"

		# to delete old data
		async with self.redis.pipeline(transaction = True) as pipe:
			await pipe.zremrangebyscore(key, 0, window_start_ms)

			await pipe.zcard(key)

			await pipe.zadd(key, {current_request: current_ms})

			await pipe.expire(key, window_seconds)

			res = await pipe.execute()
			_, current_count, _, _ = res

			if current_count >= quota:
				raise HTTPException(status_code = status.HTTP_429_TOO_MANY_REQUESTS, detail = "Limit reached")

@lru_cache
def get_rate_limiter() -> RateLimiter:
	return RateLimiter(get_redis())

@asynccontextmanager
async def lifespan(app: FastAPI):
	redis = get_redis()
	await redis.ping()
	yield
	print("Redis Start")
	await redis.close()
	print("Redis closed")

app = FastAPI(lifespan = lifespan)

def rate_limiter_factory(
		endpoint: str,
		quota: int,
		window_seconds: int
):
	async def dependency(
			request: Request,
			rate_limiter: Annotated[RateLimiter, Depends(get_rate_limiter)],
	):
		ip_address = request.client.host
		await rate_limiter.is_limited(ip_address, endpoint, quota, window_seconds)

	return dependency  # Return the function object itself

rate_limiter_sql = rate_limiter_factory(
	"sql_code", 5, 5
)
rate_limiter_python = rate_limiter_factory(
	"python_code", 3, 10
)

@app.post("/rate-limiter", dependencies = [Depends(rate_limiter_sql)])
async def send_sql_code(
		code: str = Body(embed = True),
):
	return {
		"code": code,
	}

@app.post("/pyhon/rate-limiter", dependencies = [Depends(rate_limiter_python)])
async def send_python_code(
		code: str = Body(embed = True),
):
	return {
		"code": code,
	}
