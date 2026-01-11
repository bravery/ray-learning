# Ray 示例程序工作流程解析

## 示例代码位置

`examples/01_basic_tasks.py`

## 工作流程详解

### 1. ray.init() - 集群初始化

```python
ray.init()
```

**发生了什么**：
1. 启动本地 Head 节点（GCS Server + Raylet）
2. 初始化 Object Store（Plasma）
3. 创建 Worker 进程池
4. 返回集群连接信息

```
┌─────────────────────────────────────────┐
│              本地机器                    │
│  ┌─────────────────────────────────┐   │
│  │         GCS Server              │   │
│  └─────────────────────────────────┘   │
│  ┌─────────────────────────────────┐   │
│  │           Raylet                │   │
│  │  ┌─────────┐  ┌──────────────┐  │   │
│  │  │Scheduler│  │ Object Store │  │   │
│  │  └─────────┘  └──────────────┘  │   │
│  └─────────────────────────────────┘   │
│  ┌────────┐ ┌────────┐ ┌────────┐     │
│  │Worker 1│ │Worker 2│ │Worker 3│ ... │
│  └────────┘ └────────┘ └────────┘     │
└─────────────────────────────────────────┘
```

### 2. @ray.remote 装饰器

```python
@ray.remote
def square(x):
    return x * x
```

**发生了什么**：
1. 函数被包装成 `RemoteFunction` 对象
2. 函数代码被序列化（pickle）
3. 生成唯一的 `FunctionDescriptor`
4. **注意**：此时函数还未执行，只是注册

### 3. .remote() 调用 - 任务提交

```python
future = square.remote(4)  # 返回 ObjectRef
```

**完整调用链**：

```
Python                    Cython                 C++
───────────────────────────────────────────────────────────
square.remote(4)
      │
      ▼
RemoteFunction._remote()
      │
      ├─► 序列化参数 (pickle)
      │
      ▼
worker.core_worker.submit_task()
      │
      ▼
                    CoreWorker::SubmitTask()
                          │
                          ├─► 构建 TaskSpec
                          │
                          ▼
                    NormalTaskSubmitter::SubmitTask()
                          │
                          ├─► 解析依赖
                          ├─► 加入调度队列
                          │
                          ▼
                    Raylet 调度 ──► Worker 执行
```

**返回值**：
- `ObjectRef` - 对未来结果的引用
- 任务立即返回，不等待完成
- 结果存储在 Object Store 中

### 4. ray.get() - 获取结果

```python
result = ray.get(future)  # 阻塞等待
```

**发生了什么**：

```
┌──────────────┐         ┌──────────────┐
│    Driver    │         │ Object Store │
│              │         │              │
│  ray.get()   │────────►│  查找对象    │
│              │         │              │
│   阻塞等待   │◄────────│  返回结果    │
└──────────────┘         └──────────────┘
```

1. 检查 Object Store 中是否有结果
2. 如果没有，阻塞等待任务完成
3. 从 Object Store 获取并反序列化结果

### 5. 并行执行示例

```python
futures = [square.remote(i) for i in range(4)]  # 提交 4 个任务
results = ray.get(futures)  # 等待所有完成
```

**执行时序**：

```
时间 ──────────────────────────────────────►

Driver:   submit  submit  submit  submit  wait...  get results
             │       │       │       │               │
             ▼       ▼       ▼       ▼               │
Worker 1: ████████████████ (square(0))              │
Worker 2:   ████████████████ (square(1))            │
Worker 3:     ████████████████ (square(2))          │
Worker 4:       ████████████████ (square(3))        │
                                    │               │
                                    └───────────────┘
                                    所有完成后返回
```

### 6. Task 依赖（DAG）

```python
a = add.remote(1, 2)      # ObjectRef
b = add.remote(3, 4)      # ObjectRef
c = add.remote(a, b)      # 自动等待 a, b 完成
```

**执行图**：

```
       add(1,2)          add(3,4)
          │                 │
          ▼                 ▼
     ObjectRef a       ObjectRef b
          │                 │
          └────────┬────────┘
                   │
                   ▼
              add(a, b)
                   │
                   ▼
              ObjectRef c
```

**Ray 自动处理依赖**：
1. `add(a, b)` 提交时，Ray 检测到参数是 ObjectRef
2. 任务进入等待状态，直到 a 和 b 都完成
3. 依赖完成后，任务自动调度执行

### 7. Actor 工作流程

```python
@ray.remote
class Counter:
    def __init__(self):
        self.value = 0

    def increment(self):
        self.value += 1

counter = Counter.remote()      # 创建 Actor
counter.increment.remote()      # 调用方法
```

**Actor vs Task 的区别**：

| 特性 | Task | Actor |
|------|------|-------|
| 状态 | 无状态 | 有状态 |
| 执行位置 | 任意 Worker | 固定 Worker |
| 并发 | 完全并行 | 串行（默认） |
| 生命周期 | 执行完销毁 | 显式销毁 |

**Actor 内部结构**：

```
┌─────────────────────────────────────┐
│           Actor Worker              │
│  ┌─────────────────────────────┐   │
│  │      Counter 实例            │   │
│  │  ┌─────────────────────┐    │   │
│  │  │   self.value = 0    │    │   │
│  │  └─────────────────────┘    │   │
│  └─────────────────────────────┘   │
│                                     │
│  ┌─────────────────────────────┐   │
│  │       方法调用队列           │   │
│  │  [increment, increment, ...]│   │
│  └─────────────────────────────┘   │
└─────────────────────────────────────┘
```

### 8. ray.put() - 对象共享

```python
data_ref = ray.put(large_data)  # 存入 Object Store
```

**使用场景**：
- 大对象需要被多个 Task 使用
- 避免重复序列化和传输

```
不用 ray.put():
Driver ──large_data──► Task 1
Driver ──large_data──► Task 2   # 传输 3 次
Driver ──large_data──► Task 3

使用 ray.put():
Driver ──► Object Store ◄── Task 1
              ▲          ◄── Task 2   # 只传输 1 次
              │          ◄── Task 3
         large_data
```

## 完整数据流图

```
┌─────────────────────────────────────────────────────────────────┐
│                         Driver 进程                              │
│  ┌─────────────────────────────────────────────────────────┐   │
│  │  @ray.remote                                             │   │
│  │  def square(x): return x*x                              │   │
│  │                                                          │   │
│  │  future = square.remote(4)  ─────────────────────┐      │   │
│  │                                                   │      │   │
│  │  result = ray.get(future)  ◄─────────────────────┼──┐   │   │
│  └──────────────────────────────────────────────────┼──┼───┘   │
└─────────────────────────────────────────────────────┼──┼───────┘
                                                      │  │
                     ┌────────────────────────────────┘  │
                     │  TaskSpec                         │ 结果
                     ▼                                   │
┌─────────────────────────────────────────────────────────────────┐
│                          Raylet                                  │
│  ┌──────────────┐    ┌──────────────────────────────────────┐  │
│  │   Scheduler  │    │          Object Store                │  │
│  │              │    │   ┌────────────────────────────┐    │  │
│  │  调度任务到   │    │   │  ObjectRef -> 16 (结果)    │────┼──┘
│  │  空闲 Worker │    │   └────────────────────────────┘    │
│  └──────┬───────┘    └──────────────────────────────────────┘  │
└─────────┼──────────────────────────────────────────────────────┘
          │
          ▼
┌─────────────────────┐
│      Worker         │
│  ┌───────────────┐  │
│  │ square(4)     │  │
│  │ return 16     │──┼──► 结果存入 Object Store
│  └───────────────┘  │
└─────────────────────┘
```
