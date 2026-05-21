//! 演示：在循环里持续写入，期间手动触发 sentinel failover，
//! 客户端 **完全不需要重启或修改地址**，[`SentinelPool::execute`] 会自动重试。
//!
//! 步骤示例：
//!
//! ```text
//! # 1. 启动示例
//! RUST_LOG=info cargo run --example failover
//!
//! # 2. 在另一个终端触发 failover
//! redis-cli -p 26379 SENTINEL FAILOVER mymaster
//! ```
//!
//! 你会在示例日志里看到大约 1~5 秒内的 epoch 自增、然后写入继续成功。

use std::time::Duration;

use anyhow::Result;
use redis::AsyncCommands;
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
    .max_size(8)
    .max_retries(5)
    .retry_backoff(Duration::from_millis(200));

    let pool = SentinelPool::new(cfg).await?;

    for i in 0..u64::MAX {
        let key = format!("counter:{i}");
        let res = pool
            .execute(|mut conn| {
                let key = key.clone();
                async move {
                    let _: () = conn.set(&key, i).await?;
                    let v: i64 = conn.get(&key).await?;
                    Ok::<_, redis::RedisError>(v)
                }
            })
            .await;

        match res {
            Ok(v) => println!("[{}] epoch={} ok val={v}", i, pool.epoch()),
            Err(e) => eprintln!("[{i}] err: {e}"),
        }

        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    Ok(())
}
