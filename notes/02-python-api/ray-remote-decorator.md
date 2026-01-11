# @ray.remote 装饰器完整调用链分析

## 概述

当你使用 `@ray.remote` 装饰一个函数时，Ray 会经过以下层次将任务提交到分布式系统：

```
Python 装饰器 → RemoteFunction → Cython 绑定 → C++ CoreWorker → 任务调度
```

## 详细调用流程

### 第一层：Python 装饰器入口

**文件**: `python/ray/_private/worker.py:3559-3790`

```python
@PublicAPI
def remote(*args, **kwargs):
    # 情况1: @ray.remote 直接装饰（无参数）
    if len(args) == 1 and len(kwargs) == 0 and callable(args[0]):
        return _make_remote(args[0], {})

    # 情况2: @ray.remote(num_gpus=1) 带参数装饰
    return functools.partial(_make_remote, options=kwargs)
```

**`_make_remote` 函数** (`worker.py:3371-3390`):

```python
def _make_remote(function_or_class, options):
    if inspect.isfunction(function_or_class):
        # 函数 → 创建 RemoteFunction
        return ray.remote_function.RemoteFunction(
            Language.PYTHON,
            function_or_class,
            None,
            options,
        )

    if inspect.isclass(function_or_class):
        # 类 → 创建 ActorClass
        return ray.actor._make_actor(function_or_class, options)
```

### 第二层：RemoteFunction 类

**文件**: `python/ray/remote_function.py:41-171`

```python
class RemoteFunction:
    def __init__(self, language, function, function_descriptor, task_options):
        self._function = function
        self._default_options = task_options
        self._function_name = function.__module__ + "." + function.__name__

        # 创建 .remote() 方法代理
        @wraps(function)
        def _remote_proxy(*args, **kwargs):
            return self._remote(args=args, kwargs=kwargs, **self._default_options)

        self.remote = _remote_proxy
```

### 第三层：_remote 方法 - 任务提交核心

**文件**: `python/ray/remote_function.py:314-509`

关键步骤：

1. **获取 Worker 引用**:
```python
worker = ray._private.worker.global_worker
worker.check_connected()
```

2. **首次调用时导出函数**:
```python
if self._last_export_cluster_and_job != worker.current_cluster_and_job:
    self._function_descriptor = PythonFunctionDescriptor.from_function(...)
    self._pickled_function = pickle_dumps(self._function, ...)
    worker.function_actor_manager.export(self)
```

3. **序列化参数**:
```python
list_args = ray._common.signature.flatten_args(
    self._function_signature, args, kwargs
)
```

4. **调用 CoreWorker 提交任务**:
```python
object_refs = worker.core_worker.submit_task(
    self._language,
    self._function_descriptor,
    list_args,
    name,
    num_returns,
    resources,
    max_retries,
    ...
)
```

### 第四层：Cython 绑定层

**文件**: `python/ray/_raylet.pyx:3363-3456`

Cython 代码将 Python 对象转换为 C++ 对象：

```cython
def submit_task(self, Language language, FunctionDescriptor function_descriptor, args, ...):
    cdef:
        CRayFunction ray_function
        CTaskOptions task_options
        c_vector[unique_ptr[CTaskArg]] args_vector

    # 准备 C++ 对象
    ray_function = CRayFunction(language.lang, function_descriptor.descriptor)
    prepare_args_and_increment_put_refs(self, language, args, &args_vector, ...)
    task_options = CTaskOptions(name, num_returns, c_resources, ...)

    # 调用 C++ CoreWorker
    with nogil:
        return_refs = CCoreWorkerProcess.GetCoreWorker().SubmitTask(
            ray_function, args_vector, task_options, ...
        )

    return VectorToObjectRefs(return_refs)
```

### 第五层：C++ CoreWorker

**文件**: `src/ray/core_worker/core_worker.cc:1964-2046`

```cpp
std::vector<rpc::ObjectReference> CoreWorker::SubmitTask(...) {
    // 1. 生成 TaskID
    const auto task_id = TaskID::ForNormalTask(
        worker_context_->GetCurrentJobID(),
        worker_context_->GetCurrentInternalTaskId(),
        next_task_index);

    // 2. 构建 TaskSpecification
    TaskSpecBuilder builder;
    BuildCommonTaskSpec(builder, ...);
    builder.SetNormalTaskSpec(max_retries, retry_exceptions, ...);
    TaskSpecification task_spec = std::move(builder).ConsumeAndBuild();

    // 3. 注册为待处理任务
    returned_refs = task_manager_->AddPendingTask(
        task_spec.CallerAddress(), task_spec, ...);

    // 4. 提交到调度器
    io_service_.post([this, task_spec]() mutable {
        normal_task_submitter_->SubmitTask(std::move(task_spec));
    });

    return returned_refs;
}
```

### 第六层：NormalTaskSubmitter

**文件**: `src/ray/core_worker/task_submission/normal_task_submitter.cc:34-95`

```cpp
void NormalTaskSubmitter::SubmitTask(TaskSpecification task_spec) {
    // 1. 解析依赖（等待输入 ObjectRef 就绪）
    resolver_.ResolveDependencies(task_spec, [this, task_spec](Status status) {
        task_manager_.MarkDependenciesResolved(task_spec.TaskId());

        // 2. 加入调度队列
        const SchedulingKey scheduling_key(...);
        scheduling_key_entry.task_queue.push_back(std::move(task_spec));

        // 3. 请求 Worker 执行
        RequestNewWorkerIfNeeded(scheduling_key);
    });
}
```

## 调用链总结图

```
┌─────────────────────────────────────────────────────────────────────────┐
│                           用户代码                                       │
│  @ray.remote                                                             │
│  def f(x): return x * x                                                  │
│  f.remote(4)                                                            │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ Python: ray._private.worker.remote()                                     │
│ 文件: python/ray/_private/worker.py:3559                                 │
│ 作用: 判断是函数还是类，调用 _make_remote()                                │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ Python: RemoteFunction.__init__()                                        │
│ 文件: python/ray/remote_function.py:91                                   │
│ 作用: 保存函数引用、选项，创建 .remote() 方法代理                           │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                          调用 .remote()
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ Python: RemoteFunction._remote()                                         │
│ 文件: python/ray/remote_function.py:314                                  │
│ 作用: 序列化函数和参数，调用 core_worker.submit_task()                     │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ Cython: CoreWorker.submit_task()                                         │
│ 文件: python/ray/_raylet.pyx:3363                                        │
│ 作用: Python → C++ 类型转换，调用 CCoreWorkerProcess.SubmitTask()         │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ C++: CoreWorker::SubmitTask()                                            │
│ 文件: src/ray/core_worker/core_worker.cc:1964                            │
│ 作用: 构建 TaskSpec，注册任务，提交到 NormalTaskSubmitter                  │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
┌─────────────────────────────────────────────────────────────────────────┐
│ C++: NormalTaskSubmitter::SubmitTask()                                   │
│ 文件: src/ray/core_worker/task_submission/normal_task_submitter.cc:34    │
│ 作用: 解析依赖，加入调度队列，请求 Worker                                  │
└─────────────────────────────────────────────────────────────────────────┘
                                    │
                                    ▼
                            Raylet 调度执行
```

## 关键数据结构

| 数据结构 | 位置 | 作用 |
|---------|------|------|
| `RemoteFunction` | `remote_function.py` | 包装远程函数的 Python 对象 |
| `PythonFunctionDescriptor` | `_raylet.pyx` | 函数的唯一标识（模块名+函数名+哈希） |
| `TaskSpecification` | `core_worker.cc` | 任务的完整规范（ID、函数、参数、资源） |
| `SchedulingKey` | `normal_task_submitter.cc` | 调度键（资源需求+依赖+运行时环境哈希） |

## 待研究问题

- [ ] `function_actor_manager.export()` 如何将函数导出到 GCS？
- [ ] `resolver_.ResolveDependencies()` 如何解析 ObjectRef 依赖？
- [ ] `RequestNewWorkerIfNeeded()` 如何与 Raylet 通信获取 Worker？
- [ ] 任务结果如何返回给调用者？
