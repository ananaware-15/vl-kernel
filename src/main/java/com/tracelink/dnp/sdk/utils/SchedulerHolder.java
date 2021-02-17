package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.sdk.context.ModuleContext;
import io.reactivex.Scheduler;
import io.vertx.core.Vertx;
import io.vertx.reactivex.RxHelper;

import static java.lang.String.format;

public class SchedulerHolder {

    protected Scheduler workerScheduler;
    protected Scheduler eventScheduler;
    protected Scheduler jsScheduler;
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
        String prefix = format("%s-%s-event", moduleContext.getModuleName(), moduleContext.getBuildName());
        var threadPool = TLThreadHelper.newThreadPoolExecutor(threadPoolSize, threadPoolSize, prefix);

        TLThreadHelper.setThreadPoolExecutorService(threadPool);
        eventScheduler = io.reactivex.schedulers.Schedulers.from(threadPool);

        String jsPrefix = format("%s-%s-js", moduleContext.getModuleName(), moduleContext.getBuildName());
        var jsThreadPool = TLThreadHelper.newThreadPoolExecutor(threadPoolSize, threadPoolSize, jsPrefix);

        jsScheduler = io.reactivex.schedulers.Schedulers.from(jsThreadPool);

        // Setup worker scheduler
        var workerName = format("worker-%s-%s", moduleContext.getModuleName(), moduleContext.getBuildName());
        workerScheduler = io.reactivex.schedulers.Schedulers.from(
                TLThreadHelper.newThreadPoolExecutor(threadPoolSize, threadPoolSize, workerName));

        // Setup event loop scheduler
        vertxEventLoopScheduler = RxHelper.scheduler(vertx);
    }

    public Scheduler worker() {
        return workerScheduler;
    }

    public Scheduler event() {
        return eventScheduler;
    }

    public Scheduler js() {
        return jsScheduler;
    }

    public Scheduler computation() {
        return vertxEventLoopScheduler;
    }

    public void setWorkerScheduler(Scheduler workerScheduler) {
        this.workerScheduler = workerScheduler;
    }

    public void setEventScheduler(Scheduler eventScheduler) {
        this.eventScheduler = eventScheduler;
    }

    public void setJsScheduler(Scheduler ioReturn) {
        this.jsScheduler = ioReturn;
    }

    public void setVertxEventLoopScheduler(Scheduler vertxEventLoopScheduler) {
        this.vertxEventLoopScheduler = vertxEventLoopScheduler;
    }
}
