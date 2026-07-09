#include "TimerManage.hpp"
#include"Timer.hpp"
#include"Timestamp.hpp"

namespace tulun
{
    // TimerManage::
    // int m_epollfd;
    // std::vector<struct epoll_event>  m_events;
    // std::unordered_map<int,std::shared_ptr<tulun::Timer>> m_timer;
    // bool m_stop;
    // static const size_t eventSize=16;
    // std::thread workerThread;

    TimerManage::TimerManage() : m_epollfd(-1), m_stop(false)
    {
        m_events.reserve(eventSize);
    }
    TimerManage::~TimerManage()
    {
        set_stop();
    }

    bool TimerManage::Init(int timeout)
    {
        bool ret = false;
        m_epollfd = ::epoll_create1(EPOLL_CLOEXEC);
        if (m_epollfd > 0)
        {
            m_stop = false;
            m_workerThread = std::thread(&TimerManage::loop, this, timeout);
            ret = true;
        }
        return ret;
    }

    void TimerManage::loop(int timeout)
    {
        while (!m_stop)
        {
            int n = epoll_wait(m_epollfd, m_events.data(), m_events.size(), timeout);
            for (int i = 0; i < n; i++)
            {
                int fd = m_events[i].data.fd;
                auto it = m_timers.find(fd);
                if (it != m_timers.end())
                {
                    it->second->hadle_event();
                }
            }
            if (n >= m_events.size())
            {
                m_events.resize(m_events.size() * 2);
            }
        }
    }
    void TimerManage::set_stop()
    {
        m_stop = true;
        if (m_workerThread.joinable())
        {
            m_workerThread.join();
        }
        close(m_epollfd);
        m_epollfd = -1;
    }

    void TimerManage::runAt(Timestamp time, TimerCallback cb)
    {
    }
    void TimerManage::runAfter(int delay, TimerCallback cb)
    {
    }
    void TimerManage::runEvery(int interval, TimerCallback cb)
    {
        std::shared_ptr<tulun::Timer> pt=std::make_shared<tulun::Timer>();
        pt->Init();

        struct epoll_event evt={};
        evt.data.fd=pt->get_TimerId();
        evt.events=EPOLLIN;
        if(epoll_ctl(m_epollfd,EPOLL_CTL_ADD,pt->getfd(),&evt)<0)
        {
            return;
        }
        pt->set_timer(cb,interval);
        m_timers[pt->get_TimerId()]=pt;
        return;
    }
}