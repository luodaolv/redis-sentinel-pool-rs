//! 演示 watcher 的行为：实时打印 epoch 和池子状态。
//!
//! 启动后，触发一次 failover：
//!
//! ```text
//! redis-cli -p 26379 SENTINEL FAILOVER mymaster
//! ```
//!
//! 你会在终端里看到几乎瞬时（< 1 秒，取决于 sentinel 通知速度）
//! `epoch` 增加，同时 idle 连接数会被清空。

use std::time::Duration;

use anyhow::Result;
use redis_sentinel_pool::{SentinelPool, SentinelPoolConfig};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();

    let cfg = SentinelPoolConfig::new(
        vec![
            "redis://127.0.0.1:26379",
            "redis://127.0.0.1:26380",
            "redis://127.0.0.1:26381",
        ],
        "mymaster",
    )
    .max_size(4)
    .min_idle(2)
    .enable_watcher(true);

    let pool = SentinelPool::new(cfg).await?;

    loop {
        let state = pool.inner_pool().state();
        println!(
            "epoch={} connections={} idle={}",
            pool.epoch(),
            state.connections,
            state.idle_connections,
        );
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}
