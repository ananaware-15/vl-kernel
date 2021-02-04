package com.tracelink.dnp.sdk.utils;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.reactivex.Scheduler;
import io.vertx.reactivex.core.Vertx;

import java.util.Map;

import static java.lang.String.format;

public class Schedulers {

    private static Schedulers INSTANCE = null;
    private Map<String, SchedulerHolder> schedulers;

    private Schedulers() {
        schedulers = Maps.newConcurrentMap();
    }

    public static Scheduler single() {
        return io.reactivex.schedulers.Schedulers.single();
    }

    /**
     *  Returns a Schedulers Instance
     * @return Schedulers Instance
     */
    private static Schedulers getInstance() {
        if (INSTANCE == null) {
            INSTANCE = new Schedulers();
        }

        return INSTANCE;
    }

    public static SchedulerHolder get(ModuleContext moduleContext) {
        return getInstance().getInternal(moduleContext);
    }

    public static SchedulerHolder get(String key) {
        return getInstance().getInternal(key);
    }

    public static void put(Vertx vertx, ModuleContext moduleContext, Integer threadPoolSize) {
        getInstance().putInternal(vertx, moduleContext, threadPoolSize);
    }

    public static void put(String key, SchedulerHolder holder) {
        getInstance().putInternal(key, holder);
    }

    private SchedulerHolder getInternal(ModuleContext moduleContext) {
        var key = format("%s-%s", moduleContext.getModuleName(), moduleContext.getBuildName());
        return this.schedulers.get(key);
    }

    private SchedulerHolder getInternal(String key) {
        return this.schedulers.get(key);
    }

    private void putInternal(Vertx vertx, ModuleContext moduleContext, Integer threadPoolSize) {
        var holder = new SchedulerHolder();
        holder.init(vertx.getDelegate(), moduleContext, threadPoolSize);
        var key = format("%s-%s", moduleContext.getModuleName(), moduleContext.getBuildName());

        this.schedulers.put(key, holder);
    }

    private void putInternal(String key, SchedulerHolder holder) {
        this.schedulers.put(key, holder);
    }
}
