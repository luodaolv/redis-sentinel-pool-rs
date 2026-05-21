# Docker Compose: Redis Sentinel 3 节点演练环境

这份 compose 文件用于配合 [`redis-sentinel-pool`](../) 做本地开发和 failover 演练。

## 拓扑

```text
┌───────────────────────────────────────────────────────────┐
│                       宿主机 127.0.0.1                     │
│                                                             │
│   6379 ── redis-1 (master,  AOF)                           │
│   6380 ── redis-2 (replica, AOF)                           │
│   6381 ── redis-3 (replica, AOF)                           │
│                                                             │
│  26379 ── sentinel-1                                       │
│  26380 ── sentinel-2     monitor mymaster, quorum=2        │
│  26381 ── sentinel-3                                       │
└───────────────────────────────────────────────────────────┘
```

## 关键设计：为什么能让宿主机直连

所有 redis/sentinel 容器都共享 `net` 服务的 network namespace
（`network_mode: "service:net"`）。这样：

1. **容器内部互联用 `127.0.0.1`**：sentinel 的 `monitor` 行直接写
   `127.0.0.1 6379`，replica 的 `--replicaof` 也写 `127.0.0.1 6379`；
2. **宿主机用 `127.0.0.1` + 同样的端口直连**：因为 `net` 服务上做了
   `6379:6379` / `6380:6380` / ... 的端口映射；
3. **sentinel 向客户端返回的 master / replica 地址天然就是 `127.0.0.1`**，
   宿主机上 `cargo run --example failover` 不需要修改 `hosts`、不需要
   host networking、不需要 `announce-ip` 各种 trick；
4. 跨平台一致：Linux / macOS / Windows (Docker Desktop) 都能正常工作。

## 启动

```bash
docker compose -f docker/docker-compose.yml up -d

# 等所有服务 healthy
docker compose -f docker/docker-compose.yml ps
```

## 验证拓扑

```bash
# 1. 看 master 是谁
redis-cli -p 26379 SENTINEL get-master-addr-by-name mymaster
# 期望: 1) "127.0.0.1"
#       2) "6379"

# 2. 看所有 replica
redis-cli -p 26379 SENTINEL replicas mymaster

# 3. 验证主从复制
redis-cli -p 6379 SET k1 hello
redis-cli -p 6380 GET k1   # -> "hello"
redis-cli -p 6381 GET k1   # -> "hello"
```

## 触发 failover

```bash
# 让 sentinel 主动做一次 failover
redis-cli -p 26379 SENTINEL FAILOVER mymaster
docker exec -it sentinel-1 redis-cli -p 26379 SENTINEL FAILOVER mymaster

# 大约 1~5 秒后再看 master
redis-cli -p 26379 SENTINEL get-master-addr-by-name mymaster
docker exec -it sentinel-1 redis-cli -p 26379 SENTINEL get-master-addr-by-name mymaster
# 端口会从 6379 变成 6380 或 6381
```

或者更"硬核"的方式 —— 直接干掉当前 master 容器：

```bash
docker compose -f docker/docker-compose.yml stop redis-1

# 等 down-after-milliseconds (5s) + failover-timeout 触发
redis-cli -p 26379 SENTINEL get-master-addr-by-name mymaster
```

## 配合 redis-sentinel-pool 演示

```bash
# 终端 A: 跑 failover 示例
cd ..
RUST_LOG=info,redis_sentinel_pool=debug cargo run --example failover

# 终端 B: 触发 failover
redis-cli -p 26379 SENTINEL FAILOVER mymaster
```

终端 A 中你会看到：

```text
INFO  redis_sentinel_pool::watcher: +switch-master matched, bumping epoch
[N+1] epoch=1 ok val=<N+1>
[N+2] epoch=1 ok val=<N+2>
...
```

写入完全不中断，业务侧无感。

## 清理

```bash
docker compose -f docker/docker-compose.yml down -v
```
