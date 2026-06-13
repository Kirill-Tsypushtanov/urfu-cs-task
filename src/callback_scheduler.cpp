#include "callback_scheduler.h"

#include <condition_variable>
#include <mutex>
#include <queue>
#include <thread>
#include <unordered_set>
#include <atomic>
#include <vector>

struct ScheduledTask
{
    TimePoint when;
    CallbackScheduler::TaskId id;
    std::function<void()> callback;

    bool operator>(const ScheduledTask& other) const
    {
        return when > other.when;
    }
};

class CallbackScheduler::Impl
{
public:
    Impl()
        : stop_(false)
        , next_id_(1)
    {
        worker_thread_ = std::thread(&Impl::WorkerLoop, this);
    }

    ~Impl()
    {
        {
            std::lock_guard<std::mutex> lock(mutex_);
            stop_ = true;
            cv_.notify_one();
        }
        if (worker_thread_.joinable())
        {
            worker_thread_.join();
        }
    }

    TaskId Schedule(std::function<void()> callback, TimePoint when)
    {
        TaskId id = next_id_++;

        {
            std::lock_guard<std::mutex> lock(mutex_);

            auto now = std::chrono::system_clock::now();
            if (when < now)
            {
                when = now;
            }

            tasks_.push({when, id, std::move(callback)});

            if (tasks_.top().when == when)
            {
                cv_.notify_one();
            }
        }

        return id;
    }

    bool Cancel(TaskId id)
    {
        std::lock_guard<std::mutex> lock(mutex_);

        if (cancelled_.find(id) != cancelled_.end())
        {
            return false;
        }

        cancelled_.insert(id);
        return true;
    }

private:
    void WorkerLoop()
    {
        while (true)
        {
            std::unique_lock<std::mutex> lock(mutex_);

            if (stop_ && tasks_.empty())
            {
                break;
            }

            if (tasks_.empty())
            {
                cv_.wait(lock);
                continue;
            }

            auto now = std::chrono::system_clock::now();
            ScheduledTask top = tasks_.top();

            if (top.when <= now)
            {
                tasks_.pop();

                if (cancelled_.find(top.id) != cancelled_.end())
                {
                    cancelled_.erase(top.id);
                    continue;
                }

                lock.unlock();

                try
                {
                    top.callback();
                }
                catch (...)
                {
                    // Исключения не выходят за пределы рабочего потока
                }

                lock.lock();
            }
            else
            {
                cv_.wait_until(lock, top.when);
            }
        }
    }

    std::mutex mutex_;
    std::condition_variable cv_;
    std::thread worker_thread_;
    std::priority_queue<ScheduledTask, std::vector<ScheduledTask>, std::greater<ScheduledTask>> tasks_;
    std::unordered_set<CallbackScheduler::TaskId> cancelled_;
    std::atomic<CallbackScheduler::TaskId> next_id_;
    bool stop_;
};

CallbackScheduler::CallbackScheduler()
    : impl_(std::make_unique<Impl>())
{
}

CallbackScheduler::~CallbackScheduler() = default;

CallbackScheduler::TaskId CallbackScheduler::Schedule(std::function<void()> callback, TimePoint when)
{
    return impl_->Schedule(std::move(callback), when);
}

bool CallbackScheduler::Cancel(TaskId id)
{
    return impl_->Cancel(id);
}
