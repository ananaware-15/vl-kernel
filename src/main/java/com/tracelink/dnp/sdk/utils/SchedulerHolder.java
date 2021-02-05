package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.sdk.context.ModuleContext;
import io.reactivex.Scheduler;
import io.vertx.core.Vertx;
import io.vertx.reactivex.RxHelper;

import static java.lang.String.format;

public class SchedulerHolder {

    protected Scheduler workerScheduler;
    protected Scheduler ioScheduler;
    protected Scheduler ioReturn;
    protected Scheduler vertxEventLoopScheduler;

    public SchedulerHolder() {
    }

    /**
     * Initializes a schedulerHolder class
     * @param vertx Vertx instance
     * @param moduleContext moduleContext
     * @param threadPoolSize thread pool size
     */
    public void init(Vertx vertx, ModuleContext moduleContext, Integer threadPoolSize) {

        // Setup IO scheduler
        String prefix = format("%s-%s-io", moduleContext.getModuleName(), moduleContext.getBuildName());
        var threadPool = TLThreadHelper.newThreadPoolExecutor(threadPoolSize, threadPoolSize, prefix);

        TLThreadHelper.setThreadPoolExecutorService(threadPool);
        ioScheduler = io.reactivex.schedulers.Schedulers.from(threadPool);

        String returnPrefix = format("%s-%s-io-return", moduleContext.getModuleName(), moduleContext.getBuildName());
        var returnThreadPool = TLThreadHelper.newThreadPoolExecutor(threadPoolSize, threadPoolSize, returnPrefix);

        ioReturn = io.reactivex.schedulers.Schedulers.from(returnThreadPool);

        // Setup worker scheduler
        var workerName = format("worker-%s-%s", moduleContext.getModuleName(), moduleContext.getBuildName());
        workerScheduler = io.reactivex.schedulers.Schedulers.from(
                TLThreadHelper.newThreadPoolExecutor(threadPoolSize, threadPoolSize, workerName));

        // Setup event loop scheduler
        vertxEventLoopScheduler = RxHelper.scheduler(vertx);
    }

    public Scheduler newThread() {
        return workerScheduler;
    }

    public Scheduler io() {
        return ioScheduler;
    }

    public Scheduler ioReturn() {
        return ioReturn;
    }

    public Scheduler computation() {
        return vertxEventLoopScheduler;
    }

    public void setWorkerScheduler(Scheduler workerScheduler) {
        this.workerScheduler = workerScheduler;
    }

    public void setIoScheduler(Scheduler ioScheduler) {
        this.ioScheduler = ioScheduler;
    }

    public void setIoReturnScheduler(Scheduler ioReturn) {
        this.ioReturn = ioReturn;
    }

    public void setVertxEventLoopScheduler(Scheduler vertxEventLoopScheduler) {
        this.vertxEventLoopScheduler = vertxEventLoopScheduler;
    }
}
