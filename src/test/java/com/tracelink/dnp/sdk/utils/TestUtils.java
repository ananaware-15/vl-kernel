package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.sdk.TLApplicationVerticle;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.Schedulers;
import org.mockito.BDDMockito;
import org.powermock.reflect.Whitebox;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;
import java.util.concurrent.Executors;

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
        var trampoline = Schedulers.trampoline();

        mockStatic(Schedulers.class);
        BDDMockito.given(Schedulers.trampoline()).willCallRealMethod();
        BDDMockito.given(Schedulers.io()).willReturn(trampoline);
        BDDMockito.given(Schedulers.computation()).willReturn(trampoline);
        BDDMockito.given(Schedulers.newThread()).willReturn(trampoline);

        RxJavaPlugins.setIoSchedulerHandler(s -> trampoline);
    }
}
