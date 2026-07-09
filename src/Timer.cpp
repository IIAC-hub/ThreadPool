
#include <sys/timerfd.h>

#include <unistd.h>
#include <stdio.h>
#include <string.h>
#include <iostream>
using namespace std;

#include "Timer.hpp"

namespace tulun
{
    // using TimerCallback = std::function<void(void)>;

    // class Timer

    // int m_timerId;            // 定时器ID
    // TimerCallback m_callback; // 回调函数
    // int tag;
    bool Timer::settimer(size_t interval) // 设置时间间隔 ms;毫秒
    {
        bool ret = true;
        struct itimerspec new_value = {0};                               // 创建一个空的定时器配置表,it_value      第一次多久触发
                                                                         //                      it_interval   之后每隔多久触发
        new_value.it_interval.tv_sec = (interval / 1000);                // 秒（tv_sec）
        new_value.it_interval.tv_nsec = (interval % 1000) * 1000 * 1000; // 纳秒（tv_nsec）
        new_value.it_value = new_value.it_interval;
        if(::timer_settime((void*)m_timerId,0,&new_value,nullptr)<0)
        {
            fprintf(stderr,"failer error:%s \n",strerror(errno));
            ret=false;
        }
        return ret;
    }
    Timer::Timer() : m_timerId(-1), m_callback(nullptr)
    {
    }
    Timer::~Timer()
    {
        close_timer();
    }


    bool Timer::Init()
    {
        bool res = true;
        if (m_timerId > 0)
        {
            return res;
        }
        m_timerId = ::timerfd_create(CLOCK_MONOTONIC, 0); // 用系统调用创建一个 “文件描述符式定时器"
        if (m_timerId < 0)
        {
            res = false;
        }
        return res;
    }
    bool Timer::set_timer(const TimerCallback &cb, size_t interval) // 设置定时器
    {
        bool ret = false;
        if (m_timerId > 0 && settimer(interval))
        {
            m_callback = cb;
            ret = true;
        }
        return ret;
    }
    bool Timer::reset_timer(size_t interval) // 重新设置定时器
    {
        bool ret=false;
        if(m_timerId>0&&m_callback!=nullptr&&settimer(interval))
        {
            ret=true;
        }
        return ret;
    }
    void Timer::hadle_event() // 事物处理
    {
        uint64_t expire_cnt=0;
        if(read(m_timerId,&expire_cnt,sizeof(expire_cnt))!=sizeof(expire_cnt))
        {
            return;
        }
        //fprintf(stderr,"expire_cnt %llu \n",expire_cnt);
        if(m_callback!=nullptr)
        {
            m_callback();
        }
    }
    int Timer::get_TimerId() const // 返回定时器id
    {
        return m_timerId;
    }
    bool Timer::close_timer() // 关闭定时器
    {
        bool ret=false;
        if(m_timerId>0)
        {
            close(m_timerId);
            m_timerId=-1;
            m_callback=nullptr;
            ret=true;
        }
        return ret;
    }
};
