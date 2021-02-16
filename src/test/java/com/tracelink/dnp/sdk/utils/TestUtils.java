package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.sdk.TLApplicationVerticle;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.RxUtils;
import io.reactivex.plugins.RxJavaPlugins;
import io.vertx.reactivex.core.RxHelper;
import org.mockito.BDDMockito;
import org.powermock.reflect.Whitebox;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.util.concurrent.Executors;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

public class TestUtils {

    public static <T> T createPrivateInstance(Class<T> clazz)
            throws NoSuchMethodException, IllegalAccessException, InvocationTargetException, InstantiationException {
        Constructor<T> c = clazz.getDeclaredConstructor();
        c.setAccessible(true);
        return c.newInstance();
    }

    public static void setupThreading(TLApplicationVerticle vertical) {
        Whitebox.setInternalState(vertical, "messageHandlersThreadPool", Executors.newFixedThreadPool(5));
        setupThreading();
    }

    public static void setupThreading() {
        var holder = new SchedulerHolder();
        holder.setEventScheduler(io.reactivex.schedulers.Schedulers.trampoline());
        holder.setJsScheduler(io.reactivex.schedulers.Schedulers.trampoline());
        holder.setWorkerScheduler(io.reactivex.schedulers.Schedulers.trampoline());
        holder.setVertxEventLoopScheduler(io.reactivex.schedulers.Schedulers.trampoline());

        mockStatic(Schedulers.class);
        BDDMockito.given(Schedulers.get(anyString())).willReturn(holder);
        BDDMockito.given(Schedulers.get(any(ModuleContext.class))).willReturn(holder);

        RxJavaPlugins.setIoSchedulerHandler(s -> io.reactivex.schedulers.Schedulers.trampoline());
    }
}
