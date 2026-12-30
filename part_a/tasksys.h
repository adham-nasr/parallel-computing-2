#ifndef _TASKSYS_H
#define _TASKSYS_H

#include "itasksys.h"
#include <mutex>
#include <condition_variable>
#include <thread>
#include <atomic>


/*
 * TaskSystemSerial: This class is the student's implementation of a
 * serial task execution engine.  See definition of ITaskSystem in
 * itasksys.h for documentation of the ITaskSystem interface.
 */
class TaskSystemSerial: public ITaskSystem {
    public:
        TaskSystemSerial(int num_threads);
        ~TaskSystemSerial();
        const char* name();
        void run(IRunnable* runnable, int num_total_tasks);
        TaskID runAsyncWithDeps(IRunnable* runnable, int num_total_tasks,
                                const std::vector<TaskID>& deps);
        void sync();
        int bulk_task_num;
        std::vector<std::vector<double>> t;
};

/*
 * TaskSystemParallelSpawn: This class is the student's implementation of a
 * parallel task execution engine that spawns threads in every run()
 * call.  See definition of ITaskSystem in itasksys.h for documentation
 * of the ITaskSystem interface.
 */
class TaskSystemParallelSpawn: public ITaskSystem {
    private:
        int num_threads_;
    public:
        TaskSystemParallelSpawn(int num_threads);
        ~TaskSystemParallelSpawn();
        const char* name();
        void run(IRunnable* runnable, int num_total_tasks);
        TaskID runAsyncWithDeps(IRunnable* runnable, int num_total_tasks,
                                const std::vector<TaskID>& deps);
        void sync();
        void threadProc(IRunnable* runnable,int threadId,int num_total_tasks);
        int bulk_task_num;
        std::vector< std::vector< std::vector< std::pair<int,double> > > > t;
        std::mutex mtx;
        std::condition_variable  bulk_cv;
        int shared_tasks_index;
};

/*
 * TaskSystemParallelThreadPoolSpinning: This class is the student's
 * implementation of a parallel task execution engine that uses a
 * thread pool. See definition of ITaskSystem in itasksys.h for
 * documentation of the ITaskSystem interface.
 */
class TaskSystemParallelThreadPoolSpinning: public ITaskSystem {
    private:
        int num_threads_;    
    public:
        TaskSystemParallelThreadPoolSpinning(int num_threads);
        ~TaskSystemParallelThreadPoolSpinning();
        const char* name();
        void run(IRunnable* runnable, int num_total_tasks);
        TaskID runAsyncWithDeps(IRunnable* runnable, int num_total_tasks,
                                const std::vector<TaskID>& deps);
        void sync();
        IRunnable* runnable;
		std::vector<std::thread> threads;
        int num_total_tasks,num_total_tasks_const;
        int bulk_task_num;
        std::vector< std::vector< std::vector< std::tuple<int,double,double> > > > t;
        std::mutex num_total_tasks_mtx;
        std::mutex bulk_mutex;
        std::condition_variable  bulk_cv;
        std::atomic<bool> kill;
        int completed_tasks;
        void threadProc(int threadId);


};

/*
 * TaskSystemParallelThreadPoolSleeping: This class is the student's
 * optimized implementation of a parallel task execution engine that uses
 * a thread pool. See definition of ITaskSystem in
 * itasksys.h for documentation of the ITaskSystem interface.
 */
class TaskSystemParallelThreadPoolSleeping: public ITaskSystem {
    private:
        int num_threads_;    
    public:
        TaskSystemParallelThreadPoolSleeping(int num_threads);
        ~TaskSystemParallelThreadPoolSleeping();
        const char* name();
        void run(IRunnable* runnable, int num_total_tasks);
        TaskID runAsyncWithDeps(IRunnable* runnable, int num_total_tasks,
                                const std::vector<TaskID>& deps);
        void sync();
        IRunnable* runnable;
		std::vector<std::thread> threads;
        int num_total_tasks,num_total_tasks_const;
        int bulk_task_num;
        std::vector< std::vector< std::vector< std::tuple<int,double,double> > > > t;
        std::mutex num_total_tasks_mtx;
        std::mutex bulk_mutex,done_mutex;
        std::condition_variable bulk_cv,done_cv;
        std::atomic<bool> kill;
        int completed_tasks;
        void threadProc(int threadId);
};

#endif
