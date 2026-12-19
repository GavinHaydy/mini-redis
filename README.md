# mini-redis

A small, in-memory Redis-compatible server written in Rust. It speaks the Redis
RESP2 protocol over TCP, so standard Redis clients can connect using their
normal Redis connection strings. The current store supports four value types:
strings, lists, sets, and hashes.

## Run

```sh
cargo run --bin mini-redis
```

By default the server listens on `127.0.0.1:6379`. Configure the bind address
with `MINI_REDIS_HOST` and `MINI_REDIS_PORT`:

```sh
MINI_REDIS_HOST=0.0.0.0 MINI_REDIS_PORT=6379 cargo run --bin mini-redis
```

Binding to a non-loopback interface exposes the server to that network. This
prototype does not implement authentication or TLS; use it only on a trusted,
restricted network.

## Connect from Python

Install the standard Redis client and point it at the server:

```sh
python -m pip install redis
```

```python
import redis

r = redis.Redis(host="127.0.0.1", port=6379, decode_responses=True)
r.set("greeting", "hello")
print(r.get("greeting"))
r.rpush("queue", "first", "second")
print(r.lrange("queue", 0, -1))
r.sadd("tags", "rust", "redis")
print(r.smembers("tags"))
r.hset("user:1", mapping={"name": "Ada", "language": "Python"})
print(r.hgetall("user:1"))
```

## Connect from Go

With `github.com/redis/go-redis/v9`:

```sh
go get github.com/redis/go-redis/v9
```

```go
package main

import (
	"context"
	"fmt"
	"github.com/redis/go-redis/v9"
)

func main() {
	ctx := context.Background()
	rdb := redis.NewClient(&redis.Options{Addr: "127.0.0.1:6379"})
	defer rdb.Close()
	if err := rdb.Set(ctx, "greeting", "hello", 0).Err(); err != nil {
		panic(err)
	}
	value, err := rdb.Get(ctx, "greeting").Result()
	if err != nil {
		panic(err)
	}
	fmt.Println(value)
}
```

## JetBrains database tools

In DataGrip or a JetBrains IDE with the Database Tools and SQL plugin, add a
**Redis** data source and select **standalone**. Use host `127.0.0.1`, port
`6379`, and database `0`; leave credentials empty. For a server on another
machine, use its reachable host and bind the server to an appropriate interface.
JetBrains documents the Redis data source setup [here](https://www.jetbrains.com/help/datagrip/redis.html).

The server implements a Redis command subset, not the complete Redis server
API. String, list, set, and hash commands implemented in `src/command.rs` can
be issued by clients and from the IDE's command console. Redis features such as
Redis Cluster, TLS, authentication, persistence, pub/sub, and RESP3 are not
implemented. Database tree browsing depends on the command set the IDE/driver
uses and may be limited; this compatibility layer does not yet promise full
DataGrip browser support.

## Implemented command families

The current command parser covers `PING`, `INFO`, `HELLO 2`, `CLIENT`, string
commands (`GET`, `SET`, `MGET`, `MSET`, multi-key `DEL`, `INCR`, `EXPIRE`, `TTL`), list
commands (`LPUSH`, `RPUSH`, `LPOP`, `RPOP`, `LRANGE`, `LLEN`, `LINDEX`, `LSET`),
set commands (`SADD`, multi-member `SREM`, `SMEMBERS`, set operations and related commands),
hash commands (`HSET`, `HGET`, `HDEL`, `HEXISTS`, `HGETALL`, `HKEYS`, `HVALS`,
`HLEN`, `HINCRBY`), plus `KEYS`, `SCAN` (`MATCH`/`COUNT`), `FLUSHDB`,
`TYPE`, `CONFIG GET databases`, and `SELECT` for logical databases
`0` through `7`. Each client starts in database `0`; `SELECT n` changes the
database for that connection, and `FLUSHDB` only clears the selected database.

All data is held in memory and is lost when the process exits. The database is
shared by all clients across eight independent logical databases (`0`–`7`).
