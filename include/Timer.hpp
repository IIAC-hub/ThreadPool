#include <functional>
using namespace std;

#ifndef TIMER_HPP
#define TIMER_HPP
namespace tulun
{
    using TimerCallback = std::function<void(void)>;

    class Timer
    {
    private:
        int m_timerId;            // 定时器ID
        TimerCallback m_callback; // 回调函数
        int tag;//一次性任务或周期性任务
        bool settimer(size_t interval); // 设置时间间隔
    public:
        Timer();
        ~Timer();
        Timer(const Timer &) = delete;
        Timer &operator=(const Timer &) = delete;

        bool Init();
        bool set_timer(const TimerCallback &cb, size_t interval); // 设置定时器
        bool reset_timer(size_t interval);                        // 重新设置定时器
        void hadle_event();                                       // 事物处理
        int get_TimerId() const;                                  // 返回定时器id
        bool close_timer();                                       // 关闭定时器
    };
}

#endif