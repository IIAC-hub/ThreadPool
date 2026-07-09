#include "SyncQueue_2.hpp"

#include <thread>
#include <functional>
#include <list>
#include <memory>
#include <atomic>
#include <iostream>
using namespace std;
#ifndef FIXED_THREAD_POOL_HPP
#define FIXED_THREAD_POOL_HPP

namespace tulun
{
    using TaskType = std::function<void(void)>; // 处理的任务类型是无类型

    class FiexdThreadPool
    {
    private:
        tulun::SyncQueue<TaskType> m_queue;
        std::list<std::shared_ptr<std::thread>> m_threadgroup;
        std::atomic_bool m_running; // true
        std::once_flag m_flag;      // 保证初始化只进行一次

        void Start(int numThreads)
        {
            m_running = true;
            for (int i = 0; i < numThreads; i++)
            {
                m_threadgroup.push_back(std::make_shared<std::thread>(&FiexdThreadPool::RunThread, this));
            }
            // 相当于创建智能指针来管理线程
            // std::thread tha(&FiexdThreadPool::RunThread,this);
            // std::shared_ptr<std::thread> ptha(new thread(&FiexdThreadPool::RunThread,this));
            // std::shared_ptr<std::thread> pthb=std::make_shared<std::thread>(&FiexdThreadPool::RunThread,this);
        }
        void RunThread()
        {
            while (m_running)
            {
                TaskType task;
                m_queue.Task(&task);
                if (task)
                {
                    task();
                }
            }
        }
        void StopThreadGroup() // 停止线程组工作
        {
            // m_queue.Stop();//强制停止
            m_queue.WaitQueueEmptyStop();
            m_running = false;

            for (auto &tha : m_threadgroup)
            {
                tha->join();
            }
            m_threadgroup.clear();
        }

    public:
        FiexdThreadPool(const size_t taskquesize = 2000,
                        int numthreads = std::thread::hardware_concurrency()) // 获取cpu核心数
            : m_queue(taskquesize), m_running(false)
        {
            Start(numthreads);
        }

        ~FiexdThreadPool()
        {
            if (m_running)
            {
                Stop();
            }
        }

        void Stop()
        {
            std::call_once(m_flag, [this]() -> void
                           { StopThreadGroup(); }); // 调用call_once确保只调用一次
        }

        void AddTask(const TaskType &func)
        {
            if (m_queue.Put(func) != 0)
            {
                cerr << "AddTask call task" << endl;
                func(); // 在当前主线程完成
            }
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
        }

        template <class Func, class... Args>
        auto submit(Func &&func, Args &&...args)
        {
          using RetType = decltype(func(args...));
            auto task = std::make_shared<std::packaged_task<RetType()>>(std::bind(std::forward<Func>(func), std::forward<Args>(args)...)); // packaged_task函数包装
            auto result = task->get_future();
           if( m_queue.Put([task]()->void{(*task)();})!=0)
           {
            cerr<<"submit call task"<<endl;
            (*task)();
           }
           
            return result;
        }
    };
}

#endif