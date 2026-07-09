#include "Timer.hpp"

#include <sys/epoll.h>
#include <thread>
#include <map>
#include <unordered_map>
#include <vector>
#include <memory>


using namespace std;

#ifndef TIMER_MANAGE_HPP
#define TIMER_MANAGE_HPP
namespace tulun
{
    class TimerManage
    {
    private:
        int m_epollfd;
        std::vector<struct epoll_event> m_events;
        static const size_t eventSize = 16;
        std::unordered_map<int, std::shared_ptr<tulun::Timer>> m_timers;

        bool m_stop;
        std::thread m_workerThread;
        void loop(int timeout);

    public:
        TimerManage();
        ~TimerManage();

        bool Init(int timeout);

        void set_stop();

        void runAt(Timestamp time, TimerCallback cb);
        void runAfter(int delay, TimerCallback cb);
        void runEvery(int interval, TimerCallback cb);
    };
} // namespace tulun

#endif