"""
Ray 基础示例：Tasks 和 Actors

运行方式：
    pip install ray
    python examples/01_basic_tasks.py
"""

import ray
import time

# ============================================================
# 示例 1: 基础 Task（远程函数）
# ============================================================

@ray.remote
def square(x):
    """计算平方 - 这个函数会在 Worker 进程中执行"""
    time.sleep(1)  # 模拟耗时计算
    return x * x


def demo_basic_task():
    """演示基础 Task 用法"""
    print("=" * 50)
    print("示例 1: 基础 Task")
    print("=" * 50)

    # 同步执行 4 个任务需要 4 秒
    start = time.time()

    # .remote() 返回 ObjectRef，不是实际结果
    # 任务立即被提交，不等待完成
    futures = [square.remote(i) for i in range(4)]
    print(f"提交 4 个任务，返回 ObjectRef: {futures}")

    # ray.get() 阻塞等待结果
    results = ray.get(futures)
    elapsed = time.time() - start

    print(f"结果: {results}")
    print(f"并行执行耗时: {elapsed:.2f}s (串行需要 4s)")
    print()


# ============================================================
# 示例 2: 带依赖的 Task
# ============================================================

@ray.remote
def add(x, y):
    time.sleep(0.5)
    return x + y


def demo_task_dependencies():
    """演示 Task 之间的依赖关系"""
    print("=" * 50)
    print("示例 2: Task 依赖（DAG 执行）")
    print("=" * 50)

    # 构建计算图: (1+2) + (3+4) = 10
    #
    #    add(1,2)   add(3,4)
    #        \       /
    #         add(a, b)
    #
    a = add.remote(1, 2)  # ObjectRef
    b = add.remote(3, 4)  # ObjectRef

    # 可以直接将 ObjectRef 作为参数传递
    # Ray 会自动等待依赖完成
    c = add.remote(a, b)

    result = ray.get(c)
    print(f"(1+2) + (3+4) = {result}")
    print()


# ============================================================
# 示例 3: Actor（有状态服务）
# ============================================================

@ray.remote
class Counter:
    """计数器 Actor - 状态在 Worker 进程中维护"""

    def __init__(self, init_value=0):
        self.value = init_value
        print(f"Counter 初始化，初始值: {init_value}")

    def increment(self):
        self.value += 1
        return self.value

    def get_value(self):
        return self.value


def demo_actor():
    """演示 Actor 用法"""
    print("=" * 50)
    print("示例 3: Actor（有状态服务）")
    print("=" * 50)

    # 创建 Actor 实例（在远程 Worker 中）
    counter = Counter.remote(init_value=10)
    print(f"创建 Counter Actor: {counter}")

    # 调用 Actor 方法
    # 注意：同一个 Actor 的方法调用是串行的（保证状态一致性）
    refs = [counter.increment.remote() for _ in range(5)]
    results = ray.get(refs)

    print(f"5 次 increment 的返回值: {results}")
    print(f"最终值: {ray.get(counter.get_value.remote())}")
    print()


# ============================================================
# 示例 4: 使用 ray.put() 共享大对象
# ============================================================

@ray.remote
def process_data(data_ref, index):
    """处理数据的一部分"""
    data = ray.get(data_ref)  # 从 Object Store 获取
    return sum(data[index * 100:(index + 1) * 100])


def demo_object_store():
    """演示 Object Store 用法"""
    print("=" * 50)
    print("示例 4: Object Store（大对象共享）")
    print("=" * 50)

    # 创建大数据
    large_data = list(range(1000))

    # 将数据放入 Object Store，只传输一次
    data_ref = ray.put(large_data)
    print(f"数据存入 Object Store: {data_ref}")

    # 多个 Task 共享同一份数据
    futures = [process_data.remote(data_ref, i) for i in range(10)]
    results = ray.get(futures)

    print(f"10 个分片的求和结果: {results}")
    print(f"总和: {sum(results)}")
    print()


# ============================================================
# 主程序
# ============================================================

if __name__ == "__main__":
    # 初始化 Ray（本地模式，自动启动 Head 节点）
    print("初始化 Ray...")
    ray.init()

    print(f"Dashboard URL: {ray.get_dashboard_url()}")
    print()

    try:
        demo_basic_task()
        demo_task_dependencies()
        demo_actor()
        demo_object_store()
    finally:
        # 关闭 Ray
        ray.shutdown()
        print("Ray 已关闭")
