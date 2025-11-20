/*
    fixed size thread pool.
*/
#include <iostream>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <queue>
#include <functional>
#include <utility>
#include <array>

class SyncStream {
    std::lock_guard<std::mutex> guard;
    std::ostream& stream;

    static std::mutex& get_singleton_mutex() {
        static std::mutex mut;
        return mut;
    }
public:
    SyncStream(std::ostream& _stream) : guard{ get_singleton_mutex() }, stream{ _stream } {}

    template<typename T>
    SyncStream& operator<<(T&& printable) {
        stream << printable;
        return *this;
    }
};

// thread pool.
using Task = std::function<void()>;

class TaskQueue {
    std::queue<Task> tasks;
    std::mutex mut;
    std::condition_variable cv;
    bool running = true;
public:
    void push(Task task) {
        std::lock_guard<std::mutex> guard{ mut };
        tasks.emplace(std::move(task));

        cv.notify_one();
    }

    bool pop(Task& task) {
        std::unique_lock<std::mutex> ulock{ mut };

        while (tasks.empty() && running) {
            cv.wait(ulock);
        }

        if (tasks.empty() && !running) {
            return false;
        }

        task = std::move(tasks.front());
        tasks.pop();
        return true;
    }

    void shutdown() {
        std::lock_guard<std::mutex> guard{ mut };
        running = false;
        cv.notify_all();
    }
};

template<size_t N>
class ThreadPool {
    std::array<std::thread, N> workers;
    TaskQueue queue;
public:
    ThreadPool() {
        for (size_t i = 0 ; i < N; ++i) {
            workers[i] = std::thread {
                [this](){
                    Task task;
                    while (queue.pop(task)) {
                        task();
                    }
                }
            };
        }
    }

    ~ThreadPool() {
        shutdown();
    }

    void submit(Task task) {
        queue.push(task);
    }

    void shutdown() {
        queue.shutdown();

        for (std::thread& t : workers) {
            if (t.joinable()) {
                t.join();
            }
        }
    }
};

int main() {
    ThreadPool<4> pool;

    pool.submit([](){ SyncStream{ std::cout } << "test case 1\n"; });
    pool.submit([](){ SyncStream{ std::cout } << "test case 2\n"; });
    pool.submit([](){ SyncStream{ std::cout } << "test case 3\n"; });
    pool.submit([](){ SyncStream{ std::cout } << "test case 4\n"; });
    pool.submit([](){ SyncStream{ std::cout } << "test case 5\n"; });
    return 0;
}
