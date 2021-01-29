package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.sdk.context.ModuleContext;
import io.reactivex.Scheduler;
import io.reactivex.plugins.RxJavaPlugins;
import io.vertx.core.Vertx;
import io.vertx.reactivex.RxHelper;

import static java.lang.String.format;

public class SchedulerHolder {

    protected Scheduler workerScheduler;
    protected Scheduler ioScheduler;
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

        var threadPool = TLThreadHelper.newThreadPoolExecutor(threadPoolSize,
                threadPoolSize,
                moduleContext.getModuleName() + moduleContext.getBuildName());

        TLThreadHelper.setThreadPoolExecutorService(threadPool);

        var workerName = format("worker-%s-%s", moduleContext.getModuleName(), moduleContext.getBuildName());
        var workerEx = vertx.createSharedWorkerExecutor(workerName);
        workerScheduler = RxHelper.blockingScheduler(workerEx);
        ioScheduler = io.reactivex.schedulers.Schedulers.from(threadPool);

        RxJavaPlugins.setIoSchedulerHandler(scheduler -> ioScheduler);
        RxJavaPlugins.setNewThreadSchedulerHandler(scheduler -> workerScheduler);

        vertxEventLoopScheduler = RxHelper.scheduler(vertx);
        RxJavaPlugins.setComputationSchedulerHandler(scheduler -> vertxEventLoopScheduler);
    }

    public Scheduler newThread() {
        return workerScheduler;
    }

    public Scheduler io() {
        return ioScheduler;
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

    public void setVertxEventLoopScheduler(Scheduler vertxEventLoopScheduler) {
        this.vertxEventLoopScheduler = vertxEventLoopScheduler;
    }
}
