#include "SyncQueue_3.hpp"

#include <thread>
#include <functional>
#include <list>
#include <memory>
#include <atomic>
#include <future>
#include <unordered_map>
#include <iostream>
using namespace std;
#ifndef SCHEDULED_THREAD_POOL_HPP
#define SCHEDULED_THREAD_POOL_HPP

// 缓存线程池：任务多时创建一些线程，任务少时销毁一些线程

namespace tulun
{
    using TaskType = std::function<void(void)>; // 处理的任务类型是无类型
    static const size_t InitThreadNums = 4;     // 初始值为4
    class CachedThreadPool
    {
    private:
        std::unordered_map<std::thread::id, std::shared_ptr<std::thread>> m_threadgroup;
        int m_coreTHreadSize;             // 线程数量下限
        int m_maxThreadSize;              // 线程数量上限
        std::atomic_int m_idleThreadSize; // 空闲线程个数
        std::atomic_int m_curThreadSize;  // 当前线程个数
        std::mutex m_mutex;
        std::condition_variable m_threadExit; // 线程停止条件变量
        tulun::SyncQueue<TaskType> m_queue;   // ；任务队列
        std::atomic_bool m_running;           // true
        std::once_flag m_flag;                // 保证初始化只进行一次
        int m_KeepAliveTimes;                 // 存活的秒数

        void Start(int numThreads)
        {
            m_running = true;
            m_curThreadSize = numThreads;
            for (int i = 0; i < numThreads; i++)
            {
                auto tha = std::make_shared<std::thread>(&CachedThreadPool::RunThread, this);
                std::thread::id tid = tha->get_id();
                m_threadgroup.emplace(tid, std::move(tha)); // emplace：直接在容器里构造 pair，没有临时对象
                m_idleThreadSize += 1;                      // 每构建一个线程数量+1
            }
        }
        void RunThread()
        {
            auto tid = std::this_thread::get_id();
            time_t startTime = time(nullptr);
            while (m_running)
            {
                if (m_queue.empty())
                {
                    time_t curnow = time(nullptr);
                    time_t intervalTime = curnow - startTime;
                    std::unique_lock<std::mutex> locker(m_mutex);
                    if (intervalTime >= m_KeepAliveTimes && m_curThreadSize > m_coreTHreadSize)
                    {
                        m_threadgroup.find(tid)->second->detach(); // 这里要detach分离当前线程，join会停止当前线程，等待线程跑完
                        // m_threadgroup.find(tid)->second->join();
                        m_threadgroup.erase(tid);
                        --m_curThreadSize;
                        --m_idleThreadSize;
                        m_threadExit.notify_all();
                        return;
                    }
                }
                TaskType task;
                if (m_running && m_queue.Task(&task) == 0)
                {
                    m_idleThreadSize -= 1;
                    task();
                    m_idleThreadSize += 1;
                    startTime = time(nullptr);
                }
            }
        }
        void StopThreadGroup() // 停止线程组工作
        {
            m_queue.WaitQueueEmptyStop();
            m_coreTHreadSize = 0;
            m_KeepAliveTimes = 0;
            std::unique_lock<std::mutex> locker(m_mutex);
            while (!m_threadgroup.empty())
            {
                m_threadExit.wait_for(locker, std::chrono::milliseconds(100));
            }
            m_running = (false);
        }

        void AddnewThread() // 添加新线程
        {
            std::unique_lock<std::mutex> locker(m_mutex);
            if (m_idleThreadSize <= 0 && m_curThreadSize < m_maxThreadSize)
            {
                auto tha = std::make_shared<std::thread>(&CachedThreadPool::RunThread, this);
                std::thread::id tid = tha->get_id();
                m_threadgroup.emplace(tid, std::move(tha));
                m_idleThreadSize += 1;
                m_curThreadSize += 1;
            }
        }

    public:
        CachedThreadPool(int initNumThreads = InitThreadNums, int taskQueueSize = MaxTaskCount, int KeepAliveTimes = 60)
            : m_coreTHreadSize(initNumThreads),
              m_maxThreadSize(std::thread::hardware_concurrency() + 2), // cpu核数，+2 是为了给线程池增加弹性余量，应对系统资源波动、短暂的线程空闲，同时兼容hardware_concurrency()返回 0 的情况。
              m_idleThreadSize(0),
              m_curThreadSize(0),
              m_queue(taskQueueSize),
              m_running(false),
              m_KeepAliveTimes(KeepAliveTimes)
        {
            Start(m_coreTHreadSize);
        }
        ~CachedThreadPool()
        {
            if (m_running)
            {
                Stop();
            }
        }

        void Stop()
        {
            std::call_once(m_flag, [this]() -> void
                           { StopThreadGroup(); });
        }

        void AddTask(const TaskType &func)
        {
            if (m_queue.Put(func) != 0)
            {
                func(); // 在当前主线程完成
            }
            AddnewThread();
        }

        template <class Func, class... Args>
        void AddTask(Func &&func, Args &&...args)
        {
            auto task = std::make_shared<std::packaged_task<void()>>(std::bind(std::forward<Func>(func), std::forward<Args>(args)...));
            if (m_queue.Put([task]() -> void
                            { (*task)(); }) != 0)
            {
                cerr << "AddTask call task" << endl;
                (*task)();
            }
            AddnewThread();
        }

        template <class Func, class... Args>
        auto submit(Func &&func, Args &&...args)
        {
            using RetType = decltype(func(args...));
            auto task = std::make_shared<std::packaged_task<RetType()>>(std::bind(std::forward<Func>(func), std::forward<Args>(args)...)); // packaged_task函数包装
            auto result = task->get_future();
            if (m_queue.Put([task]() -> void
                            { (*task)(); }) != 0)
            {
                cerr << "submit call task" << endl;
                (*task)();
            }
            AddnewThread();
            return result;
        }
    };
}

#endif