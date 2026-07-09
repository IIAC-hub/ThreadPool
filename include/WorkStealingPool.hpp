#include "SyncQueue_4.hpp"
#include <thread>
#include <future>
#include <memory>
#include <vector>
#include <deque>
#include <atomic>
using namespace std;

#ifndef WORKSTEALING_THREADPOOL_HPP
#define WORKSTEALING_THREADPOOL_HPP

namespace tulun
{
    using TaskType = std::function<void(void)>;

    class WorkStealingThreadPool
    {
    private:
        const size_t m_numThread; // 线程个数(固定)
        tulun::SyncQueue<TaskType> m_queue;
        std::vector<std::shared_ptr<std::thread>> m_threadgroup;
        std::atomic_bool m_running;
        std::once_flag m_flag;

    private:
        void Start(int numthreads)
        {
            m_running = true;
            m_threadgroup.reserve(numthreads);
            for (int i = 0; i < numthreads; ++i)
            {
                m_threadgroup.emplace_back(std::make_shared<std::thread>(&WorkStealingThreadPool::RunInThread, this, i));
            }
        }
        int threadIndex()       // 任务下标
        {
            static int num = 0;
            return num++ % m_numThread;
        }
        void RunInThread(const int index)
        {
            while (m_running)
            {
                std::deque<TaskType> qutask;
                if (m_queue.Task(&qutask, index) == 0)
                {
                    for (auto &task : qutask)
                    {
                        if (task)
                        {
                            task();
                        }
                    }
                }
                else
                {
                    int i = threadIndex();
                    if (i != index && m_queue.Task(&qutask, i) == 0)
                    {
                        for (auto &task : qutask)
                        {
                            if (task)
                            {
                                task();
                            }
                        }
                    }
                }
            }
        }
        void StopThreadGroup() // 停止线程工作
        {
            m_queue.WaitQueueEmptyStop();
            m_running = false;

            for (auto &tha : m_threadgroup)
            {
                tha->join();
            }
            m_threadgroup.clear();
        }

    public:
        WorkStealingThreadPool(const int qusize = 100, const int numthreads = 8)
            : m_numThread(numthreads),
              m_queue(numthreads, qusize),
              m_running(false)
        {
            Start(numthreads);
        }
        ~WorkStealingThreadPool()
        {
            if (m_running)
            {
                Stop();
            }
        }
        void Stop()//实现
        {
            std::call_once(m_flag, [this]() -> void
                           { StopThreadGroup(); });
        }

        void AddTask(const TaskType &func)
        {
            if (m_queue.Put(func, threadIndex()) != 0)
            {
                // cerr << "AddTask call task" << endl;
                func(); // 在当前主线程完成
            }
        }

        template <class Func, class... Args>
        void AddTask(Func &&func, Args &&...args)
        {
            auto task = std::make_shared<std::packaged_task<void()>>(std::bind(std::forward<Func>(func), std::forward<Args>(args)...));
            if (m_queue.Put([task]() -> void
                            { (*task)(); }, threadIndex()) != 0)
            {
                cerr << "AddTask call task" << endl;
                (*task)();
            }
        }
        template <class Func, class... Args>
        auto submit(Func &&func, Args &&...args)
        {
            using RetType = decltype(func(args...));
            auto task = std::make_shared<std::packaged_task<RetType()>>(std::bind(std::forward<Func>(func), std::forward<Args>(args)...)); // packaged_task函数包装
            auto result = task->get_future();
            if (m_queue.Put([task]() -> void
                            { (*task)(); }, threadIndex()) != 0)
            {
                cerr << "submit call task" << endl;
                (*task)();
            }

            return result;
        }
    };

}

#endif
