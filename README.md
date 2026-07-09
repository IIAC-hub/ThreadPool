# 线程池库 (ThreadPool Library)

C++17 实现的高性能线程池库，支持多种线程池模型和定时器管理。

## 项目结构

```
pthreadpool/
├── include/
│   ├── FiexdThreadPool.hpp      # 固定线程池
│   ├── CachedThreadPool.hpp     # 可缓存线程池（动态扩缩容）
│   ├── WorkStealingPool.hpp     # 工作窃取线程池
│   ├── SyncQueue_1.hpp          # 基础同步队列（阻塞版本）
│   ├── SyncQueue_2.hpp          # 同步队列（支持超时等待清空）
│   ├── SyncQueue_3.hpp          # 同步队列（超时+返回值）
│   ├── SyncQueue_4.hpp          # 多桶同步队列（工作窃取专用）
│   ├── Timer.hpp                # 定时器（timerfd 实现）
│   ├── TimerManage.hpp          # 定时器管理器（epoll 驱动）
│   ├── Timestamp.hpp            # 时间戳类型定义
│   └── threadpoolText.cpp       # 使用示例
├── src/
│   ├── Timer.cpp                # 定时器实现
│   └── TimerManage.cpp          # 定时器管理器实现
└── CMakeLists.txt               # CMake 构建配置
```

## 线程池类型

### 1. 固定线程池 (FixedThreadPool)

`FiexdThreadPool.hpp` — 固定数量工作线程，适用于负载稳定的场景。

- 构造时创建指定数量的工作线程
- 任务队列满时，提交任务会在当前线程直接执行（降级策略）
- 支持 `submit` 接口获取 `std::future` 返回值

### 2. 缓存线程池 (CachedThreadPool)

`CachedThreadPool.hpp` — 根据任务负载动态调整线程数量。

- 核心线程数下限 + 最大线程数上限
- 空闲线程超过存活时间自动回收
- 任务提交时如果无线程空闲则动态扩容

### 3. 工作窃取线程池 (WorkStealingPool)

`WorkStealingPool.hpp` — 每个线程拥有独立的双端任务队列。

- 线程优先从自己的队列取任务
- 自己的队列为空时，从其他线程队列"窃取"任务
- 有效减少锁竞争，提升并发性能

## 技术栈

- **语言**: C++17
- **并发**: `std::thread` + `std::mutex` + `std::condition_variable`
- **同步队列**: 生产者-消费者模型，支持超时等待、背压控制
- **定时器**: Linux `timerfd` + `epoll` 实现高精度定时
- **构建**: CMake 3.10+

## 编译运行

### 环境要求

- Linux 操作系统
- g++ 7+ (支持 C++17)
- CMake 3.10+

### 编译

```bash
cd pthreadpool
mkdir build && cd build
cmake ..
make
```

## 使用示例

```cpp
#include "FiexdThreadPool.hpp"

// 创建固定线程池（任务队列大小 2000，线程数为 CPU 核心数）
tulun::FiexdThreadPool pool(2000);

// 提交任务
pool.AddTask([]() {
    std::cout << "Hello from thread pool!" << std::endl;
});

// 提交任务并获取返回值
auto future = pool.submit([](int a, int b) -> int {
    return a + b;
}, 10, 20);
int result = future.get();  // 30
```

## 核心设计

### 同步队列演进

| 版本 | 特性 |
|------|------|
| SyncQueue_1 | 基础阻塞队列，支持超时 Put |
| SyncQueue_2 | 新增 WaitQueueEmptyStop，优雅停机 |
| SyncQueue_3 | Task 支持返回值，while 等待改进 |
| SyncQueue_4 | 多桶队列，每个线程独立队列，支持工作窃取 |

### 优雅停机

所有线程池都支持优雅停机：
1. 等待任务队列清空
2. 通知所有工作线程退出
3. `join()` 等待所有线程结束

### 线程安全

- 使用 `std::mutex` + `std::condition_variable` 保护共享数据
- `std::call_once` 保证 `Stop()` 只执行一次
- `std::atomic_bool` 控制线程运行状态
