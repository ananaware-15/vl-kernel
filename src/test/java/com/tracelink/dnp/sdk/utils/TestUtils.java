package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.Schedulers;
import org.junit.Assert;
import org.mockito.BDDMockito;

import java.lang.reflect.Constructor;
import java.lang.reflect.InvocationTargetException;

import static org.powermock.api.mockito.PowerMockito.mockStatic;

public class TestUtils {

    private static boolean ignoreSetupThreading = false;

    public static <T> T createPrivateInstance(Class<T> clazz)
            throws NoSuchMethodException, IllegalAccessException, InvocationTargetException, InstantiationException {
        Constructor<T> c = clazz.getDeclaredConstructor();
        c.setAccessible(true);
        return c.newInstance();
    }

    public static void ignoreNextSetupThreading() {
        ignoreSetupThreading = true;
    }

    public static void setupThreading() {
        if (!ignoreSetupThreading) {
            var trampoline = Schedulers.trampoline();

            mockStatic(Schedulers.class);
            BDDMockito.given(Schedulers.trampoline()).willCallRealMethod();
            BDDMockito.given(Schedulers.io()).willReturn(trampoline);
            BDDMockito.given(Schedulers.computation()).willReturn(trampoline);
            BDDMockito.given(Schedulers.newThread()).willReturn(trampoline);

            RxJavaPlugins.setIoSchedulerHandler(s -> trampoline);
        }
        ignoreSetupThreading = false;
    }

    public static void sleep(long ms) {
        Try.run(() -> Thread.sleep(ms));
    }

    public static <T> T assertTry(Try<T> theTry) {
        if (theTry.isFailure()) {
            theTry.getCause().printStackTrace();
            Assert.fail("Expecting Try.isSuccess()");
        }
        return theTry.get();
    }

    public static <T extends Throwable> T assertTry(Try<?> theTry, Class<T> expectedExceptionClass) {
        if (theTry.isSuccess()) {
            Assert.fail("Expecting Try.isFailure()");
        }

        Throwable throwable = theTry.getCause();
        if (!expectedExceptionClass.isInstance(theTry.getCause())) {
            Assert.fail("Expecting: " + expectedExceptionClass.getName() + "; Got: " + throwable.getClass().getName());
        }

        return expectedExceptionClass.cast(throwable);
    }
}
