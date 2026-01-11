# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## 项目目的

这是一个用于学习和研究 Ray 项目工作原理的仓库。包含 Ray v2.53.0 源码和学习笔记。

## Ray 简介

Ray 是一个统一的分布式计算框架，用于扩展 AI 和 Python 应用。核心组件包括：
- **Ray Core**: 分布式运行时（Tasks、Actors、Objects）
- **Ray Data**: 可扩展的数据集处理
- **Ray Train**: 分布式训练
- **Ray Tune**: 超参数调优
- **RLlib**: 强化学习库
- **Ray Serve**: 模型服务

## 学习资源

### 核心论文
- [Ray 论文 (2017)](https://arxiv.org/abs/1712.05889) - 原始设计
- [Ray 架构白皮书](https://docs.google.com/document/d/1tBw9A4j62ruI5omIJbMxly-la5w4q_TjyJgJL_jN2fI/preview) - 最新架构
- [Ownership 论文](https://www.usenix.org/system/files/nsdi21-wang.pdf) - 分布式 futures 系统

### 官方文档
- https://docs.ray.io/en/latest/ray-core/walkthrough.html - Ray Core 入门
- https://docs.ray.io/en/latest/ray-contribute/getting-involved.html - 开发者指南

## 建议学习路径

1. **理解核心概念**: Tasks、Actors、ObjectRef
2. **Python API 层**: `python/ray/remote_function.py`, `python/ray/actor.py`
3. **Cython 绑定层**: `python/ray/_raylet.pyx`
4. **C++ 核心运行时**:
   - `src/ray/core_worker/` - Worker 进程实现
   - `src/ray/raylet/` - 本地调度器
   - `src/ray/gcs/` - 全局控制服务
   - `src/ray/object_manager/` - 分布式对象存储

## Build Commands

### Python Development Install (Editable Mode)
```bash
# Full install with all extras
cd python && pip install -e ".[all]"

# Minimal install (core only)
cd python && pip install -e .

# Install with specific extras
cd python && pip install -e ".[data,serve,tune]"

# Skip native build (for Python-only changes)
SKIP_BAZEL_BUILD=1 pip install -e "python[all]" --no-deps
```

### Native Build (Bazel)
```bash
# Build all Python components
bazel build //:gen_ray_pkg

# Build with specific config
bazel build --config=debug //:gen_ray_pkg

# Build C++ components
bazel build //cpp:gen_ray_cpp_pkg

# Build Java components
bazel build //java:gen_ray_java_pkg
```

## Test Commands

### Running Python Tests
```bash
# Run single test file
pytest python/ray/tests/test_basic.py -v

# Run single test function
pytest python/ray/tests/test_basic.py::test_function_name -v

# Run with specific timeout (default is 180s)
pytest python/ray/tests/test_file.py --timeout=300

# Run tests for specific component
pytest python/ray/data/tests/ -v
pytest python/ray/serve/tests/ -v
pytest python/ray/tune/tests/ -v
pytest rllib/tests/ -v
```

### Running Bazel Tests
```bash
# Run C++ tests
bazel test //src/ray/...

# Run with CI configuration
bazel test --config=ci //path/to:test_target
```

## Lint Commands

### Pre-commit (Recommended)
```bash
pip install pre-commit
pre-commit run --all-files

# Run specific hook
pre-commit run ruff --all-files
pre-commit run black --all-files
pre-commit run mypy --all-files
```

### Individual Linters
```bash
# Python linting with ruff
ruff check .
ruff check --fix .  # auto-fix

# Python formatting with black
black python/

# C++ formatting
clang-format -i src/ray/**/*.cc src/ray/**/*.h

# Bazel file formatting
buildifier -r .
```

## Code Architecture

### Directory Structure
- `python/ray/` - Python API and implementation
- `src/ray/` - C++ core runtime (raylet, GCS, object manager)
- `rllib/` - Reinforcement learning library
- `java/` - Java API
- `cpp/` - C++ API wrapper

### Core Components (src/ray/)
- `gcs/` - Global Control Service: cluster metadata, actor/job management
- `raylet/` - Local scheduler: task scheduling, resource management
- `core_worker/` - Worker process: task execution, object handling
- `object_manager/` - Distributed object store
- `pubsub/` - Internal pub/sub system
- `rpc/` - gRPC service definitions

### Python Ray Modules (python/ray/)
- `_raylet.pyx` - Cython bindings to C++ core
- `actor.py` - Actor implementation
- `remote_function.py` - Remote function decorator
- `data/` - Ray Data (scalable datasets)
- `serve/` - Ray Serve (model serving)
- `train/` - Ray Train (distributed training)
- `tune/` - Ray Tune (hyperparameter tuning)
- `dashboard/` - Web dashboard
- `autoscaler/` - Cluster autoscaling

### Key Abstractions
- **Tasks**: Stateless remote functions (`@ray.remote`)
- **Actors**: Stateful worker processes (`@ray.remote` on classes)
- **Objects**: Immutable distributed values (`ray.put()`, `ObjectRef`)

## Code Style

- Python: Black formatter, Ruff linter (line length 88)
- C++: clang-format (C++17 standard)
- Bazel: buildifier
- Imports: isort with custom section ordering (see pyproject.toml)

## Environment Variables

- `RAY_DEBUG_BUILD=debug|asan|tsan` - Build with debugging/sanitizers
- `SKIP_BAZEL_BUILD=1` - Skip native compilation for Python-only changes
- `RAY_DISABLE_EXTRA_CPP=1` - Disable C++ API build
- `BAZEL_ARGS` - Pass additional flags to bazel

## Supported Python Versions
Python 3.9, 3.10, 3.11, 3.12, 3.13
