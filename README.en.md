# redis-sentinel-pool

[简体中文](README.md) | **English**

A **Sentinel-aware asynchronous Redis connection pool** built on top of the `sentinel` module of [`redis`](https://crates.io/crates/redis) **1.2.1** and the [`bb8`](https://crates.io/crates/bb8) connection pool.

Design goals:

- **Transparent master failover for application code**: after a Sentinel-driven master switch, the application *does not* need to change any address or restart the process. The next `pool.get()` call will return a connection pointing at the new master.
- **Sub-second awareness**: an optional background watcher subscribes directly to Sentinel's `+switch-master` Pub/Sub channel and invalidates *the entire pool* the moment a switch is observed.
- **Zero-intrusion API**: what you borrow is a plain `redis::aio::MultiplexedConnection`, so every `redis::AsyncCommands` / `redis::cmd!` keeps working as-is.
- **Optional automatic retry**: `SentinelPool::execute(|conn| async { ... })` transparently swaps the connection and retries when the underlying error is "connection-level / transient", so the call site reads just like talking to a single-node Redis.

---

## Add the dependency

```toml
[dependencies]
redis-sentinel-pool = { path = "../redis-sentinel-rs" }   # or the crates.io version once published
tokio = { version = "1", features = ["full"] }
redis = { version = "1.2.1", features = ["aio", "tokio-comp"] }
```

> This crate already does `pub use redis;`, so you can also reach the upstream types through `redis_sentinel_pool::redis::AsyncCommands`.

---

## Minimal example

```rust
use redis::AsyncCommands;
use redis_sentinel_pool::{SentinelPool, SentinelPoolConfig};

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cfg = SentinelPoolConfig::new(
        vec![
            "redis://127.0.0.1:26379",
            "redis://127.0.0.1:26380",
            "redis://127.0.0.1:26381",
        ],
        "mymaster",
    )
    .max_size(32)
    .redis_password("your-pass");      // optional

    let pool = SentinelPool::new(cfg).await?;

    let mut conn = pool.get().await?;
    let _: () = conn.set("hello", "world").await?;
    let val: String = conn.get("hello").await?;
    println!("hello = {val}");
    Ok(())
}
```

## Making failover fully transparent

```rust
let result: Option<String> = pool
    .execute(|mut conn| async move { conn.get("some-key").await })
    .await?;
```

Internally, `execute` will:

1. Call `pool.get().await` to borrow a connection;
2. Run the closure;
3. If it fails with a *retryable* error (IO error, `RetryMethod::Reconnect` / `WaitAndRetry` / `RetryImmediately`, etc.), proactively call `force_refresh()` to invalidate the whole pool, then `sleep(backoff * attempt)` and retry;
4. Once retries are exhausted, return [`SentinelPoolError::RetryExhausted`].

---

## How it works

```text
┌─────────────────┐        +switch-master           ┌─────────────────┐
│ application code│ ◀──────────────────────────── │ Sentinel cluster │
│  pool.get()     │                                │ (26379/26380/...)│
│  pool.execute() │                                └────────┬────────┘
└────────┬────────┘                                         │
         │ borrow                                            │ subscribe
         ▼                                                   ▼
┌─────────────────┐  bump_epoch on failover  ┌──────────────────────┐
│ bb8::Pool       │ ◀──────────────────────│ Watcher (background)  │
│  + Manager      │                         └──────────────────────┘
└────────┬────────┘
         │ async_get_connection()  ───►  ask Sentinel for the current master every time
         ▼
┌─────────────────┐
│  master node    │
└─────────────────┘
```

- **Manager** implements `bb8::ManageConnection`:
  - `connect()`: creates a `MultiplexedConnection` to the current master through the shared `SentinelClient::async_get_connection()`, stamping it with the current `epoch`.
  - `is_valid()`: runs `PING` on every checkout, and additionally issues `ROLE` when needed to verify the node is still a master (so we never hand out a connection to a freshly demoted ex-master).
  - `has_broken()`: any connection whose birth epoch is behind the global epoch is treated as broken immediately.
- **Watcher** background task: subscribes to Sentinel's `+switch-master` channel; whenever an event relevant to this service is received it calls `bump_epoch()`, invalidating every stale connection in the pool within sub-seconds. The watcher is *decoupled* from the pool itself — disabling it (`enable_watcher(false)`) still lets the pool recover on the first failure and switch over to the new master, just a bit slower.

---

## Configuration options

| Method                            | Default      | Description                                                              |
| --------------------------------- | ------------ | ------------------------------------------------------------------------ |
| `max_size`                        | `16`         | Maximum number of connections in the pool                                |
| `min_idle`                        | `None`       | Minimum number of pre-warmed idle connections                            |
| `connection_timeout`              | `5s`         | Timeout when borrowing a connection                                      |
| `idle_timeout`                    | `600s`       | Maximum idle lifetime for a connection                                   |
| `max_lifetime`                    | `1800s`      | Maximum total lifetime of a single connection                            |
| `verify_role_on_checkout`         | `true`       | Send an extra `ROLE` on checkout to confirm the node is still master     |
| `max_retries`                     | `3`          | Maximum attempts of the `execute` family                                 |
| `retry_backoff`                   | `100ms`      | Base retry backoff; each retry multiplies it by the attempt number       |
| `enable_watcher`                  | `true`       | Whether to enable the background `+switch-master` watcher                |
| `watcher_reconnect_backoff`       | `2s`         | Reconnect backoff for the watcher after a disconnect                     |
| `redis_db / username / password`  | `None`       | Auth credentials for the target Redis nodes                              |
| `redis_protocol`                  | `RESP2`      | Redis protocol version                                                   |
| `redis_tls_mode`                  | `None`       | Whether to use TLS to Redis nodes (requires the `tls` feature)           |

---

## Running the examples

The repository ships with a **3-node Sentinel docker compose** that brings up a local environment in one shot
(no `hosts` edits required, cross-platform, reachable from the host through plain `127.0.0.1`):

```bash
docker compose -f docker/docker-compose.yml up -d
redis-cli -p 26379 SENTINEL get-master-addr-by-name mymaster
```

See [`docker/README.md`](docker/README.md) for details.

Three Rust examples are bundled in the repo:

```bash
# Minimal usage
RUST_LOG=info cargo run --example basic

# Failover drill: keep doing set/get in a loop, then trigger a sentinel failover by hand
RUST_LOG=info,redis_sentinel_pool=debug cargo run --example failover
# In another terminal:
redis-cli -p 26379 SENTINEL FAILOVER mymaster

# Watch the watcher and the epoch in real time
RUST_LOG=info,redis_sentinel_pool=debug cargo run --example with_watcher
```

---

## TLS support

Enable the `tls` feature to use TLS:

```toml
redis-sentinel-pool = { version = "0.1", features = ["tls"] }
```

```rust
let cfg = SentinelPoolConfig::new(vec!["redis://..."], "mymaster")
    .redis_tls_mode(redis::TlsMode::Secure);
```

---

## License

Dual-licensed under MIT OR Apache-2.0.
