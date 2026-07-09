#include <deque>
#include <mutex>
#include <vector>
#include <condition_variable>
using namespace std;

#ifndef SYNC_QUEUE_4_HPP
#define SYNC_QUEUE_4_HPP

namespace tulun
{
    const size_t MaxTaskCount = 500;
    template <class T>
    class SyncQueue
    {
    private:
        std::vector<std::deque<T>> m_queue;
        size_t m_bucketSize;        // vector=>thread num
        size_t m_maxSize;           // deque大小
        mutable std::mutex m_mutex; // mutable去常性关键字，在常方法里也能被修改
        std::condition_variable m_notEmpty;
        std::condition_variable m_notFull;
        std::condition_variable m_waitStop; // 超时等待条件变量

        int m_waitTime;  // 等待时间（等待没有任务就停止）
        bool m_needStop; // 为true，同步队列停止工作
        int m_timeout;   // 超时时间单位ms

        bool IsFull(const int index) const
        {
            bool full = m_queue[index].size() >= m_maxSize;
            return full;
        }
        bool IsEmpty() const
        {
            bool empty = m_queue.empty();
            return empty;
        }

        template <class F>
        int Add(F &&task, const int index)
        {
            std::unique_lock<std::mutex> locker(m_mutex);
            // m_notFull.wait(locker, [this]() -> bool
            //               { return m_needStop || !IsFull() }); // 1.弃锁 2.阻塞 3.等待被唤醒 4.获锁判断

            while (!m_needStop && IsFull(index))
            {
                std::cv_status tag = m_notFull.wait_for(locker, std::chrono::milliseconds(m_timeout));
                if (tag == std::cv_status::timeout) // std::cv_status表示条件变量操作结果的两种状态timeout和no_timeout
                {
                    return -1;
                }
            }
            if (m_needStop)
            {
                return -2;
            }
            m_queue[index].push_back(std::forward<F>(task));
            m_notEmpty.notify_all();
            return 0;
        }

    public:
        SyncQueue(int bucketsize,int maxsize = MaxTaskCount, int timeout = 100)
            : m_bucketSize(bucketsize), m_maxSize(maxsize), m_timeout(timeout), m_waitTime(timeout), m_needStop(false) // runing
        {
            m_queue.resize(m_bucketSize);//resize预留实体存在
        }
        ~SyncQueue()
        {
            if (!m_needStop)
            {
                Stop();
            }
        }

        int Put(const T &task, const int index)
        {
            return Add(task,index);
        }
        int Put(T &&task, const int index)
        {
            return Add(std::forward<T>(task), index); // 完美转发，forward判断如果是左值，就把task还原成左值引用，让push_back做拷贝
        } // 如果是右值，让push_back做移动

        // 消费者
        int Task(std::deque<T> *pdeq, const int index) // 获取整个同步队列的任务

        {
            assert(pdeq != nullptr);
            std::unique_lock < std::mutex locker(m_mutex);
            while (!m_needStop && IsEmpty())
            {
                auto tag = m_notEmpty.wait_for(locker, std::chrono::microseconds(m_waitTime));
                if (tag == std::cv_status::timeout)
                    return -1;
            }
            if (m_needStop)
                return -2;
            *pdeq = std::move(m_queue[index]); // 取走所有任务
            m_notFull.notify_all();
            m_waitStop.notify_all(); // 每次取得任务后唤醒一下
            return 0;
        }

        // 消费者
        int Task(T *ps, const int index) // 获取一个任务
        {
            assert(ps != nullptr);
            std::unique_lock < std::mutex locker(m_mutex);
            while (!m_needStop && m_queue[index].empty())
            {
                auto tag = m_notEmpty.wait_for(locker, std::chrono::microseconds(m_waitTime));
                if (tag == std::cv_status::timeout)
                    return -1;
            }
            if (m_needStop)
                return -2;
            *ps = m_queue[index].front();
            m_queue[index].pop_front();
            m_notFull.notify_all();
            m_waitStop.notify_all(); // 每次取得任务后唤醒一下
            return 0;
        }

        void Stop()
        {
            {
                std::unique_lock<std::mutex> locker(m_mutex);
                m_needStop = true;
            }
            m_notEmpty.notify_all();
            m_notFull.notify_all();
        }
        void WaitQueueEmptyStop() // 等待队列为空
        {
            std::unique_lock<std::mutex> locker(m_mutex);
            {
                for (int i = 0; i < m_bucketSize; i++)
                {
                    while (!m_queue[i].empty())
                    {
                        m_waitStop.wait_for(locker, std::chrono::milliseconds(m_waitTime));
                    }
                }
                m_needStop = true;
                m_notEmpty.notify_all();
                m_notFull.notify_all();
            }
        }
        bool empty() const
        {
            std::unique_lock<std::mutex> locker(m_mutex);
            return m_queue.empty();
        }
        bool full(const int index) const
        {
            std::unique_lock<std::mutex> locker(m_mutex);
            return m_queue[index].size() >= m_maxSize;
        }
        size_t Size(const int index) const
        {
            std::unique_lock<std::mutex> locker(m_mutex);
            return m_queue[index].size();
        }
        size_t Count(const int index) const
        {
            return m_queue[index].size();
        }
        size_t TotalTaskNum() const
        {
            std::unique_lock<std::mutex> locker(m_mutex);
            size_t total = 0;
            for (int i = 0; i < m_bucketSize; i++)
            {
                total += m_queue[i].size();
            }
            return total;
        }

        void PrintTaskInfo() const
        {
            std::unique_lock<std::mutex> locker(m_mutex);
            for (int i = 0; i < m_bucketSize; i++)
            {
                printf("%d 桶中的任务数量：%d \n", i, m_queue[i].size());
            }
            printf("\n========================\n");
        }
    }; // namespace tulun
}

#endif