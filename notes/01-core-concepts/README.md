# Ray 核心概念

## 三大核心抽象

### 1. Tasks（任务）
无状态的远程函数，使用 `@ray.remote` 装饰器定义。

```python
@ray.remote
def f(x):
    return x * x

# 异步调用，返回 ObjectRef
future = f.remote(4)

# 阻塞获取结果
result = ray.get(future)  # 16
```

**源码位置**: `python/ray/remote_function.py`

### 2. Actors（角色）
有状态的工作进程，使用 `@ray.remote` 装饰类。

```python
@ray.remote
class Counter:
    def __init__(self):
        self.value = 0

    def increment(self):
        self.value += 1
        return self.value

# 创建 Actor 实例
counter = Counter.remote()

# 调用方法
ray.get(counter.increment.remote())  # 1
ray.get(counter.increment.remote())  # 2
```

**源码位置**: `python/ray/actor.py`

### 3. Objects（对象）
不可变的分布式值，通过 `ObjectRef` 引用。

```python
# 显式创建对象
obj_ref = ray.put([1, 2, 3])

# 获取对象
data = ray.get(obj_ref)
```

## 系统架构概览

```
┌─────────────────────────────────────────────────────────────┐
│                      Driver Process                          │
│                   (用户 Python 程序)                          │
└─────────────────────────────────────────────────────────────┘
                              │
                              ▼
┌─────────────────────────────────────────────────────────────┐
│                    Global Control Service (GCS)              │
│              集群元数据、Actor 管理、Job 管理                   │
│                  源码: src/ray/gcs/                          │
└─────────────────────────────────────────────────────────────┘
                              │
              ┌───────────────┼───────────────┐
              ▼               ▼               ▼
┌───────────────────┐ ┌───────────────────┐ ┌───────────────────┐
│      Node 1       │ │      Node 2       │ │      Node 3       │
│  ┌─────────────┐  │ │  ┌─────────────┐  │ │  ┌─────────────┐  │
│  │   Raylet    │  │ │  │   Raylet    │  │ │  │   Raylet    │  │
│  │  本地调度器  │  │ │  │  本地调度器  │  │ │  │  本地调度器  │  │
│  └─────────────┘  │ │  └─────────────┘  │ │  └─────────────┘  │
│  ┌─────────────┐  │ │  ┌─────────────┐  │ │  ┌─────────────┐  │
│  │Object Store │  │ │  │Object Store │  │ │  │Object Store │  │
│  │  对象存储    │  │ │  │  对象存储    │  │ │  │  对象存储    │  │
│  └─────────────┘  │ │  └─────────────┘  │ │  └─────────────┘  │
│  ┌─────────────┐  │ │  ┌─────────────┐  │ │  ┌─────────────┐  │
│  │   Workers   │  │ │  │   Workers   │  │ │  │   Workers   │  │
│  │  工作进程    │  │ │  │  工作进程    │  │ │  │  工作进程    │  │
│  └─────────────┘  │ │  └─────────────┘  │ │  └─────────────┘  │
└───────────────────┘ └───────────────────┘ └───────────────────┘
```

## 关键源码文件

| 概念 | Python 层 | C++ 层 |
|------|-----------|--------|
| Task | `remote_function.py` | `src/ray/core_worker/core_worker.cc` |
| Actor | `actor.py` | `src/ray/core_worker/actor_manager.cc` |
| ObjectRef | `_raylet.pyx` | `src/ray/core_worker/store_provider/` |
| 调度 | - | `src/ray/raylet/scheduling/` |
| GCS | `_private/gcs_utils.py` | `src/ray/gcs/gcs_server/` |

## 待研究问题

- [ ] `@ray.remote` 装饰器的完整执行流程
- [ ] Task 是如何被调度到 Worker 的？
- [ ] ObjectRef 如何实现跨节点访问？
- [ ] Actor 的生命周期管理
- [ ] GCS 如何保证高可用？
