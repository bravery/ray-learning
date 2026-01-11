# Ray 集群启动流程

## 概述

Ray 集群由两类节点组成：
- **Head 节点**：运行 GCS Server、Monitor、Dashboard，是集群的控制中心
- **Worker 节点**：运行 Raylet，连接到 Head 节点加入集群

## 启动命令

```bash
# 启动 Head 节点
ray start --head --port=6379

# Worker 节点加入集群
ray start --address='<head-ip>:6379'
```

## 详细启动流程

### 1. 命令入口

**文件**: `python/ray/scripts/scripts.py:682`

```python
@cli.command()
def start(node_ip_address, address, port, head, ...):
    # 创建 RayParams 配置对象
    ray_params = ray._private.parameter.RayParams(...)

    if head:
        # Head 节点
        node = ray._private.node.Node(ray_params, head=True, ...)
    else:
        # Worker 节点
        bootstrap_address = services.canonicalize_bootstrap_address(address)
        ray_params.gcs_address = bootstrap_address
        node = ray._private.node.Node(ray_params, head=False, ...)
```

### 2. Node 类初始化

**文件**: `python/ray/_private/node.py:64`

```python
class Node:
    def __init__(self, ray_params, head=False, ...):
        # 1. 如果是 Worker 节点，先连接 GCS 获取配置
        if not self.head:
            self._init_gcs_client()

        # 2. 启动 Reaper 进程（用于清理孤儿进程）
        if spawn_reaper:
            self.start_reaper_process()

        # 3. Head 节点启动特有进程
        if head:
            self.start_head_processes()

        # 4. 所有节点启动 Raylet
        self.start_ray_processes()
```

### 3. Head 节点启动流程

**文件**: `python/ray/_private/node.py:1357`

```python
def start_head_processes(self):
    # 1. 启动 GCS Server（全局控制服务）
    self.start_gcs_server()

    # 2. 写入集群信息到 KV Store
    self._write_cluster_info_to_kv()

    # 3. 启动 Monitor（自动扩缩容）
    if not self._ray_params.no_monitor:
        self.start_monitor()

    # 4. 启动 Ray Client Server（可选）
    if self._ray_params.ray_client_server_port:
        self.start_ray_client_server()

    # 5. 启动 Dashboard API Server
    self.start_api_server()
```

### 4. 所有节点启动 Raylet

**文件**: `python/ray/_private/node.py:1386`

```python
def start_ray_processes(self):
    # 1. Worker 节点从 GCS 获取系统配置
    if not self.head:
        global_state = ray._private.state.GlobalState()
        self._config = global_state.get_system_config()

    # 2. 配置 Object Store（Plasma）
    plasma_directory, object_store_memory = determine_plasma_store_config(...)

    # 3. 启动日志监控
    if self._ray_params.include_log_monitor:
        self.start_log_monitor()

    # 4. 启动 Raylet（核心！）
    self.start_raylet(plasma_directory, object_store_memory)
```

### 5. GCS Server 启动

**文件**: `python/ray/_private/services.py:1434`

```python
def start_gcs_server(...):
    command = [
        GCS_SERVER_EXECUTABLE,  # C++ 可执行文件
        f"--log_dir={log_dir}",
        f"--gcs_server_port={gcs_server_port}",
        f"--metrics-agent-port={metrics_agent_port}",
        f"--node-ip-address={node_ip_address}",
        f"--session-name={session_name}",
    ]

    # 如果使用外部 Redis
    if redis_address:
        command += [f"--redis_address={redis_ip}"]

    return start_ray_process(command, PROCESS_TYPE_GCS_SERVER)
```

### 6. Raylet 启动

**文件**: `python/ray/_private/services.py:1518`

Raylet 是本地调度器和对象管理器的组合，每个节点都运行一个。

```python
def start_raylet(gcs_address, node_ip_address, ...):
    command = [
        RAYLET_EXECUTABLE,  # C++ 可执行文件
        f"--gcs-address={gcs_address}",
        f"--node-ip-address={node_ip_address}",
        f"--object-store-memory={object_store_memory}",
        f"--plasma-directory={plasma_directory}",
        ...
    ]
    return start_ray_process(command, PROCESS_TYPE_RAYLET)
```

## 启动时序图

```
┌──────────────────────────────────────────────────────────────────────────┐
│                         HEAD 节点启动                                     │
└──────────────────────────────────────────────────────────────────────────┘

ray start --head
      │
      ▼
┌─────────────┐
│ Node.__init__│
│  head=True  │
└──────┬──────┘
       │
       ▼
┌─────────────────────┐
│ start_head_processes │
└──────────┬──────────┘
           │
    ┌──────┴──────┐
    ▼             ▼
┌────────┐  ┌─────────┐
│  GCS   │  │ Monitor │
│ Server │  │ Process │
└───┬────┘  └─────────┘
    │
    ▼
┌─────────────────────┐
│ start_ray_processes │
└──────────┬──────────┘
           │
           ▼
    ┌─────────────┐
    │   Raylet    │
    │ (调度+存储)  │
    └─────────────┘
           │
           ▼
    集群就绪，等待连接


┌──────────────────────────────────────────────────────────────────────────┐
│                         WORKER 节点加入                                   │
└──────────────────────────────────────────────────────────────────────────┘

ray start --address=<head>:6379
      │
      ▼
┌─────────────┐
│ Node.__init__│
│  head=False │
└──────┬──────┘
       │
       ▼
┌───────────────────┐
│ _init_gcs_client  │  ◄── 连接 Head 节点的 GCS
└────────┬──────────┘
         │
         ▼
┌─────────────────────┐
│ start_ray_processes │
└──────────┬──────────┘
           │
           ▼
    ┌─────────────┐
    │   Raylet    │  ◄── 向 GCS 注册自己
    │ (调度+存储)  │
    └─────────────┘
           │
           ▼
    节点加入集群成功
```

## 各进程职责

| 进程 | 运行位置 | 职责 |
|------|----------|------|
| **GCS Server** | 仅 Head | 集群元数据存储、Actor 管理、节点管理、资源广播 |
| **Monitor** | 仅 Head | 自动扩缩容、故障检测 |
| **Dashboard** | 仅 Head | Web UI、Job 提交 API |
| **Raylet** | 所有节点 | 本地任务调度、Worker 进程管理、对象存储 |
| **Log Monitor** | 所有节点 | 日志收集和聚合 |
| **Worker** | 所有节点 | 执行 Task 和 Actor 方法（按需启动） |

## 关键源码文件

| 组件 | Python 入口 | C++ 实现 |
|------|-------------|----------|
| ray start | `scripts/scripts.py:682` | - |
| Node 管理 | `_private/node.py:52` | - |
| 进程启动 | `_private/services.py` | - |
| GCS Server | - | `src/ray/gcs/gcs_server/` |
| Raylet | - | `src/ray/raylet/` |
| Object Store | - | `src/ray/object_manager/` |

## 待研究问题

- [ ] GCS Server 如何存储和同步集群状态？
- [ ] Raylet 如何向 GCS 注册节点资源？
- [ ] Worker 进程是如何按需启动的？
- [ ] 节点故障时如何检测和恢复？
