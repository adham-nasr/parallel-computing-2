#include "tasksys.h"
#include <iostream>
#include <string>
#include <cstdlib>
#include <ctime>
#include <fstream>       // Fixes: variable 'std::ofstream out' has incomplete type
#include "CycleTimer.h" 
#include <iomanip>

extern std::string g_current_test_name;

IRunnable::~IRunnable() {}

ITaskSystem::ITaskSystem(int num_threads) {}
ITaskSystem::~ITaskSystem() {}

/*
 * ================================================================
 * Serial task system implementation
 * ================================================================
 */

const char* TaskSystemSerial::name() {
    return "Serial";
}

TaskSystemSerial::TaskSystemSerial(int num_threads): ITaskSystem(num_threads) {
    this->bulk_task_num = 0;
    this->t.resize(2000);
    for (auto& row : this->t) {
        row.reserve(2000);
    }
}

TaskSystemSerial::~TaskSystemSerial() {
    std::string filename = g_current_test_name + "_" + this->name()  + ".csv";
    // std::srand(static_cast<unsigned int>(std::time(nullptr)));
    // int num = std::rand() % 100 + 1;
    // std::ofstream out("times_math2"+std::to_string((num))+".csv");
    std::ofstream out(filename);
    for (int r = 0; r < this->bulk_task_num; r++) {
        for (size_t i = 0; i < this->t[r].size(); i++) {
            out << r << "," << i << "," << this->t[r][i] << "\n";
        }
    }
}

void TaskSystemSerial::run(IRunnable* runnable, int num_total_tasks) {
    double start_time,end_time;
    for (int i = 0; i < num_total_tasks; i++) {
        start_time = CycleTimer::currentSeconds();
        runnable->runTask(i, num_total_tasks);
        end_time = CycleTimer::currentSeconds();
        this->t[this->bulk_task_num].push_back((end_time-start_time)* 1e6);
    }
    this->bulk_task_num++;
}

TaskID TaskSystemSerial::runAsyncWithDeps(IRunnable* runnable, int num_total_tasks,
                                          const std::vector<TaskID>& deps) {
    // You do not need to implement this method.
    return 0;
}

void TaskSystemSerial::sync() {
    // You do not need to implement this method.
    return;
}

/*
 * ================================================================
 * Parallel Task System Implementation
 * ================================================================
 */

const char* TaskSystemParallelSpawn::name() {
    return "Parallel + Always Spawn";
}

TaskSystemParallelSpawn::TaskSystemParallelSpawn(int num_threads): ITaskSystem(num_threads) {
    
    this->num_threads_ = num_threads;

    this->bulk_task_num = 0;
    this->t.resize(2000);
    for (auto& row : this->t) {
        row.resize(num_threads);
        for(auto& col : row)
            col.reserve(500);
    }
}

TaskSystemParallelSpawn::~TaskSystemParallelSpawn() {
    std::string filename = g_current_test_name + "_" + "Parallel_and_Always_Spawn"  + ".csv";
    std::ofstream out(filename);
    for (int r = 0; r < this->bulk_task_num; r++) {
        for (size_t th = 0; th < this->t[r].size(); th++) {
            for (size_t tsk = 0; tsk < this->t[r][th].size(); tsk++){
                out << r << "," << th+1 << "," << this->t[r][th][tsk].first << "," << this->t[r][th][tsk].second << "\n";
            }
        }
    }
}

void TaskSystemParallelSpawn::threadProc(IRunnable* runnable,int threadId,int num_total_tasks){
    // std::cout << "running thread " << threadId << std::endl;
    double start_time,end_time;
    int current_task = 0;
    while(current_task < num_total_tasks)
    {
        start_time = CycleTimer::currentSeconds();
        {
            std::lock_guard<std::mutex> lock(mtx);
            current_task = this->shared_tasks_index++;
        }
        if(current_task < num_total_tasks)
            runnable->runTask(current_task, num_total_tasks);
        end_time = CycleTimer::currentSeconds();
        this->t[this->bulk_task_num][threadId].push_back({current_task,(end_time-start_time)* 1e6});
    }
//    std:: cout << "ending thread " << threadId << std::endl;
}

void TaskSystemParallelSpawn::run(IRunnable* runnable, int num_total_tasks) {


    //
    // TODO: CS149 students will modify the implementation of this
    // method in Part A.  The implementation provided below runs all
    // tasks sequentially on the calling thread.
    //
    this->shared_tasks_index =0;

    

    std::vector<std::thread> threads;
    for(int i=0;i<this->num_threads_;i++)
    {
        threads.push_back(std::thread(&TaskSystemParallelSpawn::threadProc,this,runnable,i,num_total_tasks));
    }

    for(int i=0;i<this->num_threads_;i++)
    {
        threads[i].join();
    }

    this->bulk_task_num++;


}

TaskID TaskSystemParallelSpawn::runAsyncWithDeps(IRunnable* runnable, int num_total_tasks,
                                                 const std::vector<TaskID>& deps) {
    // You do not need to implement this method.
    return 0;
}

void TaskSystemParallelSpawn::sync() {
    // You do not need to implement this method.
    return;
}

/*
 * ================================================================
 * Parallel Thread Pool Spinning Task System Implementation
 * ================================================================
 */

const char* TaskSystemParallelThreadPoolSpinning::name() {
    return "Parallel + Thread Pool + Spin";
}

TaskSystemParallelThreadPoolSpinning::TaskSystemParallelThreadPoolSpinning(int num_threads): ITaskSystem(num_threads) {
    
    this->num_threads_ = num_threads;

    this->bulk_task_num = 0;
    this->t.resize(2000);
    for (auto& row : this->t) {
        row.resize(num_threads);
        for(auto& col : row)
            col.reserve(500);
    }
	
	this->kill = false;
    this->num_total_tasks = 0;
    this->num_total_tasks_const = 0;
    this->runnable = NULL;
    this->completed_tasks = 0;
   /////////////////////
    for(int i=0;i<this->num_threads_;i++)
    {
        this->threads.push_back(std::thread(&TaskSystemParallelThreadPoolSpinning::threadProc,this,i));
    }
 

}

TaskSystemParallelThreadPoolSpinning::~TaskSystemParallelThreadPoolSpinning() {
	
	this->kill=1;

	
	for (auto& t : this->threads) {
        if (t.joinable()) {
            t.join();      // 2. Wait for them to actually exit before members are freed
        }
    }


	
    std::string filename = g_current_test_name + "_" + "Parallel_and_Thread_Pool_Spinning"  + ".csv";
    std::ofstream out(filename);
    out << std::fixed << std::setprecision(3);
    for (int r = 0; r < this->bulk_task_num; r++) {
        for (size_t th = 0; th < this->t[r].size(); th++) {
            for (size_t tsk = 0; tsk < this->t[r][th].size(); tsk++){
                int task_id;
                double start_time, end_time; 

                std::tie(task_id, start_time, end_time) = this->t[r][th][tsk];
                out << r << "," << th+1 << "," << task_id << "," << start_time << "," << end_time << "\n";
            }
        }
    }
}


void TaskSystemParallelThreadPoolSpinning::threadProc(int threadId){
    // std::cout << "running thread " << threadId << std::endl;
    double start_time,end_time;
    int current_task = 0;
    while(!(this->kill))
    {
        while(this->num_total_tasks > 0)
        {
            start_time = CycleTimer::currentSeconds();
            {
                std::lock_guard<std::mutex> lock(this->num_total_tasks_mtx);
                current_task = --this->num_total_tasks;
            }
            if(current_task >= 0)
            {
                this->runnable->runTask(current_task, this->num_total_tasks_const);
                end_time = CycleTimer::currentSeconds();
                this->t[this->bulk_task_num][threadId].push_back({current_task,start_time* 1e6,end_time* 1e6});
                {
                    std::lock_guard<std::mutex> lock(this->bulk_mutex);
                    this->completed_tasks ++;
                    if(this->completed_tasks == this->num_total_tasks_const)
                    {
                        this->bulk_cv.notify_one();
                    }
                }
            }
        }
    }
//    std:: cout << "ending thread " << threadId << std::endl;
}


void TaskSystemParallelThreadPoolSpinning::run(IRunnable* runnable, int num_total_tasks) {


    //
    // TODO: CS149 students will modify the implementation of this
    // method in Part A.  The implementation provided below runs all
    // tasks sequentially on the calling thread.
    //
    this->runnable = runnable;
    this->num_total_tasks_const = num_total_tasks;
    this->completed_tasks = 0;
    /// GIVE SIGNAL TO START
     {
        std::lock_guard<std::mutex> lock(this->num_total_tasks_mtx);
        this->num_total_tasks = num_total_tasks;
    }

    // wait until all finish
    {
        std::unique_lock<std::mutex> lck(this->bulk_mutex);
        while (this->completed_tasks < this->num_total_tasks_const) this->bulk_cv.wait(lck);
    }

    this->bulk_task_num ++;


}

TaskID TaskSystemParallelThreadPoolSpinning::runAsyncWithDeps(IRunnable* runnable, int num_total_tasks,
                                                              const std::vector<TaskID>& deps) {
    // You do not need to implement this method.
    return 0;
}

void TaskSystemParallelThreadPoolSpinning::sync() {
    // You do not need to implement this method.
    return;
}

/*
 * ================================================================
 * Parallel Thread Pool Sleeping Task System Implementation
 * ================================================================
 */

const char* TaskSystemParallelThreadPoolSleeping::name() {
    return "Parallel + Thread Pool + Sleep";
}

TaskSystemParallelThreadPoolSleeping::TaskSystemParallelThreadPoolSleeping(int num_threads): ITaskSystem(num_threads) {
    
    this->num_threads_ = num_threads;

    this->bulk_task_num = 0;
    this->t.resize(2000);
    for (auto& row : this->t) {
        row.resize(num_threads);
        for(auto& col : row)
            col.reserve(500);
    }
	
	this->kill = false;
    this->num_total_tasks = 0;
    this->num_total_tasks_const = 0;
    this->runnable = NULL;
    this->completed_tasks = 0;
   /////////////////////
    for(int i=0;i<this->num_threads_;i++)
    {
        this->threads.push_back(std::thread(&TaskSystemParallelThreadPoolSleeping::threadProc,this,i));
    }
}

TaskSystemParallelThreadPoolSleeping::~TaskSystemParallelThreadPoolSleeping() {
    
    {
        std::lock_guard<std::mutex> lock(this->bulk_mutex);
        this->kill=1;
    }
    this->bulk_cv.notify_all();


	
	for (auto& t : this->threads) {
        if (t.joinable()) {
            t.join();      // 2. Wait for them to actually exit before members are freed
        }
    }


	
    std::string filename = g_current_test_name + "_" + "Parallel_and_Thread_Pool_Sleeping"  + ".csv";
    std::ofstream out(filename);

    out << std::fixed << std::setprecision(3);
    for (int r = 0; r < this->bulk_task_num; r++) {
        for (size_t th = 0; th < this->t[r].size(); th++) {
            for (size_t tsk = 0; tsk < this->t[r][th].size(); tsk++){
                int task_id;
                double start_time, end_time; 

                std::tie(task_id, start_time, end_time) = this->t[r][th][tsk];
                out << r << "," << th+1 << "," << task_id << "," << start_time << "," << end_time << "\n";
            }
        }
    }
}

void TaskSystemParallelThreadPoolSleeping::threadProc(int threadId){
    // std::cout << "running thread " << threadId << std::endl;
    double start_time,end_time;
    int current_task = 0;
    while(!(this->kill))
    {
        while(true)
        {
            // start_time = CycleTimer::currentSeconds();
            {
                std::lock_guard<std::mutex> lock(this->num_total_tasks_mtx);
                current_task = --this->num_total_tasks;
            }
            if(current_task >= 0)
            {
                this->runnable->runTask(current_task, this->num_total_tasks_const);
                // end_time = CycleTimer::currentSeconds();
                // this->t[this->bulk_task_num][threadId].push_back({current_task,start_time* 1e6,end_time* 1e6});
                {
                    std::lock_guard<std::mutex> lock(this->done_mutex);
                    this->completed_tasks ++;
                    if(this->completed_tasks == this->num_total_tasks_const)
                    {
                        this->done_cv.notify_one();
                    }
                }
            }
            else{
                break;
            }
        }
        {
            std::unique_lock<std::mutex> lock(this->bulk_mutex);
            while(!(this->kill) && this->num_total_tasks <= 0)
            {
                this->bulk_cv.wait(lock);
            }
        }
    }
//    std:: cout << "ending thread " << threadId << std::endl;
}

void TaskSystemParallelThreadPoolSleeping::run(IRunnable* runnable, int num_total_tasks) {


    //
    // TODO: CS149 students will modify the implementation of this
    // method in Parts A and B.  The implementation provided below runs all
    // tasks sequentially on the calling thread.
    //
    this->runnable = runnable;

    /// GIVE SIGNAL TO START
    {
        std::lock_guard<std::mutex> lock(this->bulk_mutex);
        std::lock_guard<std::mutex> lock2(this->num_total_tasks_mtx);
        this->num_total_tasks_const = num_total_tasks;
        this->completed_tasks = 0;
        this->num_total_tasks = num_total_tasks;
    }
    this->bulk_cv.notify_all();

    // wait until all finish
    {
        std::unique_lock<std::mutex> lck(this->done_mutex);
        while (this->completed_tasks < this->num_total_tasks_const) this->done_cv.wait(lck);
    }

    this->bulk_task_num ++;
}

TaskID TaskSystemParallelThreadPoolSleeping::runAsyncWithDeps(IRunnable* runnable, int num_total_tasks,
                                                    const std::vector<TaskID>& deps) {


    //
    // TODO: CS149 students will implement this method in Part B.
    //

    return 0;
}

void TaskSystemParallelThreadPoolSleeping::sync() {

    //
    // TODO: CS149 students will modify the implementation of this method in Part B.
    //

    return;
}
