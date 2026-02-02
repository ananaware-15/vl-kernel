package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.sdk.EnvironmentUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.http.HttpClient;
import io.vertx.reactivex.core.http.HttpClientRequest;
import io.vertx.reactivex.core.http.HttpClientResponse;
import org.junit.Assert;
import org.powermock.api.mockito.PowerMockito;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ScheduledExecutorService;

import static org.mockito.ArgumentMatchers.any;

public class TestUtils {

    public static String JS_DIRECTORY = EnvironmentUtils.getValue("JS_DIRECTORY", "./build/output/js");

    private static final SchedulersMock SCHEDULERS_MOCK = new SchedulersMock();

    public static void setupThreading() {
        SCHEDULERS_MOCK.setup();
    }

    public static void setupThreading(ScheduledExecutorService executorService) {
        SCHEDULERS_MOCK.setup(executorService);
    }

    public static void restoreThreading() {
        SCHEDULERS_MOCK.restore();
    }

    public static void sleep(long ms) {
        Try.run(() -> Thread.sleep(ms));
    }

    public static void setupMicrometerMetrics() {
        VertxPrometheusOptions vertxPrometheusOptions = new VertxPrometheusOptions().setEnabled(true);
        MicrometerMetricsOptions options = new MicrometerMetricsOptions()
                .setPrometheusOptions(vertxPrometheusOptions)
                .setJvmMetricsEnabled(true)
                .setEnabled(true);

        BackendRegistries.setupBackend(options, null);
    }

    public static void closeMicrometerMetrics() {
        BackendRegistries.getDefaultNow().close();
    }

    public static <T> T assertTry(Try<T> theTry) {
        if (theTry.isFailure()) {
            var cause = theTry.getCause();
            String msg = String.format("Expecting Try.isSuccess(), instead: %s : %s",
                    cause.getClass().getName(), cause.getMessage());

            UnitTestUtils.createUnitTestLogger(TestUtils.class).error(msg, cause);
            sleep(10);
            Assert.fail(msg);
        }
        return theTry.get();
    }

    public static <T extends Throwable> T assertTry(Try<?> theTry, Class<T> expectedExceptionClass) {
        if (theTry.isSuccess()) {
            Assert.fail("Expecting Try.isFailure()");
        }

        Throwable throwable = theTry.getCause();
        if (!expectedExceptionClass.isInstance(theTry.getCause())) {
            theTry.getCause().printStackTrace();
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

    public static String getJarResourceFullPath(String jarResourceRelativePath) {
        return Objects.requireNonNull(TestUtils.class.getClassLoader().getResource(jarResourceRelativePath)).getPath();
    }
}
