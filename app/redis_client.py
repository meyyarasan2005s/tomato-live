"""Minimal asyncio Redis (RESP2) client: pooling, pipelines, scripts, pub/sub."""
import asyncio
import hashlib
import ssl
from urllib.parse import unquote, urlparse


class RedisError(Exception):
    pass


def _encode(args) -> bytes:
    out = [b"*%d\r\n" % len(args)]
    for a in args:
        b = a if isinstance(a, bytes) else str(a).encode()
        out.append(b"$%d\r\n%s\r\n" % (len(b), b))
    return b"".join(out)


class Connection:
    def __init__(self, reader, writer):
        self.reader, self.writer = reader, writer

    async def send(self, *commands):
        self.writer.write(b"".join(_encode(c) for c in commands))
        await self.writer.drain()

    async def read(self):
        line = await self.reader.readline()
        if not line.endswith(b"\r\n"):
            raise ConnectionError("redis connection closed")
        kind, body = line[:1], line[1:-2]
        if kind == b"+":
            return body.decode()
        if kind == b"-":
            return RedisError(body.decode())  # returned so pipelines stay in sync
        if kind == b":":
            return int(body)
        if kind == b"$":
            n = int(body)
            if n < 0:
                return None
            return (await self.reader.readexactly(n + 2))[:-2].decode()
        if kind == b"*":
            n = int(body)
            return None if n < 0 else [await self.read() for _ in range(n)]
        raise ConnectionError("bad redis reply")

    def close(self):
        self.writer.close()


class Redis:
    def __init__(self, url: str, pool_size: int = 32):
        self.url = urlparse(url)
        self._free: list[Connection] = []
        self._slots = asyncio.Semaphore(pool_size)

    async def connect(self) -> Connection:
        u = self.url
        ctx = ssl.create_default_context() if u.scheme == "rediss" else None
        reader, writer = await asyncio.open_connection(u.hostname, u.port or 6379, ssl=ctx)
        conn = Connection(reader, writer)
        setup = []
        if u.password:
            setup.append(("AUTH", unquote(u.username or "default"), unquote(u.password)))
        if u.path.strip("/"):
            setup.append(("SELECT", u.path.strip("/")))
        if setup:
            await conn.send(*setup)
            for _ in setup:
                reply = await conn.read()
                if isinstance(reply, RedisError):
                    raise reply
        return conn

    async def pipeline(self, commands: list) -> list:
        async with self._slots:
            conn = self._free.pop() if self._free else await self.connect()
            try:
                await conn.send(*commands)
                replies = [await conn.read() for _ in commands]
            except BaseException:  # includes cancellation: the stream is now unusable
                conn.close()
                raise
            self._free.append(conn)
        for r in replies:
            if isinstance(r, RedisError):
                raise r
        return replies

    async def __call__(self, *args):
        return (await self.pipeline([args]))[0]

    async def hgetall(self, key: str) -> dict:
        flat = await self("HGETALL", key)
        return dict(zip(flat[::2], flat[1::2]))

    async def script(self, source: str, *args):
        """Run a Lua script atomically. Keys are built inside the script (single node)."""
        sha = hashlib.sha1(source.encode()).hexdigest()
        try:
            return await self("EVALSHA", sha, 0, *args)
        except RedisError as e:
            if not str(e).startswith("NOSCRIPT"):
                raise
            return await self("EVAL", source, 0, *args)

    async def close(self):
        while self._free:
            self._free.pop().close()
