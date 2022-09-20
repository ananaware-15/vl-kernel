package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.http.HttpClient;
import io.vertx.reactivex.core.http.HttpClientRequest;
import io.vertx.reactivex.core.http.HttpClientResponse;
import org.junit.Assert;
import org.mockito.BDDMockito;
import org.powermock.api.mockito.PowerMockito;

import java.util.Optional;

import static org.mockito.ArgumentMatchers.any;
import static org.powermock.api.mockito.PowerMockito.mockStatic;

public class TestUtils {

    private static boolean ignoreSetupThreading = false;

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

    public static String getCallerMethodName() {
        return getCallerMethodName(1);
    }

    @SuppressWarnings("OptionalGetWithoutIsPresent")
    public static String getCallerMethodName(int depth) {
        return StackWalker.getInstance()
                .walk(stream -> stream.skip(depth).findFirst().get())
                .getMethodName();
    }

    public static Vertx setupVertxMock() {
        Vertx vertx = PowerMockito.mock(Vertx.class);

        VertxUtils vertxUtils = PowerMockito.mock(VertxUtils.class);
        PowerMockito.when(vertxUtils.getVertx()).thenReturn(Optional.of(vertx));
        PowerMockito.mockStatic(VertxUtils.class);
        PowerMockito.when(VertxUtils.getInstance()).thenReturn(vertxUtils);

        return vertx;
    }

    public static void setupVertxHttpClientSuccess() {
        Vertx vertx = setupVertxMock();
        setupVertxHttpClientSuccess(vertx);
        setupThreading();
    }

    public static void setupVertxHttpClientSuccess(Vertx vertx) {
        HttpClientResponse response = PowerMockito.mock(HttpClientResponse.class);
        PowerMockito.when(response.statusCode()).thenReturn(200);
        PowerMockito.when(response.rxEnd()).thenReturn(Completable.complete());

        HttpClientRequest request = PowerMockito.mock(HttpClientRequest.class);
        PowerMockito.when(request.rxSend()).thenReturn(Single.just(response));

        HttpClient httpClient = PowerMockito.mock(HttpClient.class);
        PowerMockito.when(httpClient.rxRequest(any())).thenReturn(Single.just(request));

        PowerMockito.when(vertx.createHttpClient()).thenReturn(httpClient);
    }
}
