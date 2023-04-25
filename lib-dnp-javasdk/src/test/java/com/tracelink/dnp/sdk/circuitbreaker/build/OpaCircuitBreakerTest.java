package com.tracelink.dnp.sdk.circuitbreaker.build;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.sdk.EnvironmentUtils;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.config.TLCircuitBreakerConfig;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.TestUtils;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.http.ConnectionPoolTooBusyException;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.http.HttpClient;
import io.vertx.reactivex.core.http.HttpClientRequest;
import io.vertx.reactivex.core.http.HttpClientResponse;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.Mock;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.List;

import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({CircuitBreaker.class, Schedulers.class, VertxUtils.class, EnvironmentUtils.class})
public class OpaCircuitBreakerTest {

    @Mock
    private HttpClientRequest request;

    @Mock
    private HttpClientResponse response;

    private ContextLogger logger;

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + OpaCircuitBreakerTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + OpaCircuitBreakerTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        TestUtils.setupThreading();

        PowerMockito.mockStatic(EnvironmentUtils.class);
        PowerMockito.when(EnvironmentUtils.getValue(anyString(), anyBoolean())).thenReturn(true);

        response = PowerMockito.mock(HttpClientResponse.class);
        request = PowerMockito.mock(HttpClientRequest.class);
        PowerMockito.when(response.rxEnd()).thenReturn(Completable.complete());

        HttpClient httpClient = PowerMockito.mock(HttpClient.class);
        PowerMockito.when(httpClient.rxRequest(any())).thenReturn(Single.just(request));

        Vertx vertx = TestUtils.setupVertxMock();
        PowerMockito.when(vertx.createHttpClient()).thenReturn(httpClient);

        logger = PowerMockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
    }

    @Test
    public void testStatusCodeRetryWithHealthCheck() {
        PowerMockito.when(request.rxSend()).thenReturn(Single.just(response));
        PowerMockito.when(response.statusCode()).thenReturn(503).thenReturn(500).thenReturn(200);

        createCircuitBreaker();
        verifyInfoLogs();

        // Should be 1 WARN log when it cannot connect
        List<Throwable> exs = verifyWarnLogs(2);
        assertThat(exs.get(0), is(instanceOf(ServiceTemporaryUnavailableException.class)));
        assertThat(exs.get(0).getMessage(), is("Invalid response from OPA server, statusCode [503]"));
        assertThat(exs.get(1), is(instanceOf(ServiceTemporaryUnavailableException.class)));
        assertThat(exs.get(1).getMessage(), is("Invalid response from OPA server, statusCode [500]"));
    }

    @Test
    public void testRxSendRetryWithHealthCheck() {
        Throwable expected = new ConnectionPoolTooBusyException("Expected");

        PowerMockito.when(request.rxSend()).thenReturn(Single.error(expected)).thenReturn(Single.just(response));
        PowerMockito.when(response.statusCode()).thenReturn(200);

        createCircuitBreaker();
        verifyInfoLogs();

        // Should be 1 WARN log when it cannot connect
        Throwable ex = verifyWarnLogs(1).get(0);
        assertThat(ex, is(instanceOf(ConnectionPoolTooBusyException.class)));
        assertThat(ex.getMessage(), is(expected.getMessage()));
    }

    @Test
    public void testOpaCBForHealthBundleCheck() {
        PowerMockito.when(EnvironmentUtils.getValue("OPA_ENABLE", false)).thenReturn(true);
        PowerMockito.when(EnvironmentUtils.getValue("DISABLE_OPA_BUNDLE_CHECK", false)).thenReturn(false);
        PowerMockito.when(request.rxSend()).thenReturn(Single.just(response));
        PowerMockito.when(response.statusCode()).thenReturn(200);

        createCircuitBreaker();

        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> logArg = ArgumentCaptor.forClass(Object.class);
        Mockito.verify(logger, Mockito.times(2)).info(logMsg.capture(), logArg.capture());
    }

    @Test
    public void testRxSendRetryForHealthBundleCheck() {
        Throwable expected = new ConnectionPoolTooBusyException("Expected");

        PowerMockito.when(EnvironmentUtils.getValue("OPA_ENABLE", false)).thenReturn(true);
        PowerMockito.when(EnvironmentUtils.getValue("DISABLE_OPA_BUNDLE_CHECK", false)).thenReturn(false);
        PowerMockito.when(request.rxSend()).thenReturn(Single.error(expected)).thenReturn(Single.just(response));
        PowerMockito.when(response.statusCode()).thenReturn(200);

        createCircuitBreaker();
        verifyInfoLogs();

        // Should be 1 WARN log when it cannot connect
        Throwable ex = verifyWarnLogs(1).get(0);
        assertThat(ex, is(instanceOf(ConnectionPoolTooBusyException.class)));
        assertThat(ex.getMessage(), is(expected.getMessage()));
    }

    @Test
    public void testStatusCodeRetryWithHealthBundleCheck() {
        PowerMockito.when(EnvironmentUtils.getValue("OPA_ENABLE", false)).thenReturn(true);
        PowerMockito.when(EnvironmentUtils.getValue("DISABLE_OPA_BUNDLE_CHECK", false)).thenReturn(false);
        PowerMockito.when(request.rxSend()).thenReturn(Single.just(response));
        PowerMockito.when(response.statusCode()).thenReturn(503).thenReturn(500).thenReturn(200);

        createCircuitBreaker();
        verifyInfoLogs();

        // Should be 1 WARN log when it cannot connect
        List<Throwable> exs = verifyWarnLogs(2);
        assertThat(exs.get(0), is(instanceOf(ServiceTemporaryUnavailableException.class)));
        assertThat(exs.get(0).getMessage(), is("Invalid response from OPA server, statusCode [503]"));
        assertThat(exs.get(1), is(instanceOf(ServiceTemporaryUnavailableException.class)));
        assertThat(exs.get(1).getMessage(), is("Invalid response from OPA server, statusCode [500]"));
    }

    @SuppressWarnings("rawtypes")
    private void createCircuitBreaker() {
        MetricRegistry metricRegistry = PowerMockito.mock(MetricRegistry.class);
        PowerMockito.doAnswer(inv -> inv.getArgument(1))
                .when(metricRegistry).gauge(anyString(), any(), any(), ArgumentMatchers.<Pair>any());

        Timer timer = PowerMockito.mock(Timer.class);
        PowerMockito.doReturn(timer).when(metricRegistry).timer(anyString(), ArgumentMatchers.<Pair>any());

        OpaCircuitBreaker.builder()
                .withName(getClass().getSimpleName())
                .withLogger(logger)
                .withType(TLCircuitBreakerType.RESOURCE)
                .withConfig(new TLCircuitBreakerConfig())
                .withCloseCallback(this::closeCallback)
                .withMetricRegistry(metricRegistry)
                .build();
    }

    /**
     * Should be 2 INFO logs, init started and init success.
     */
    private void verifyInfoLogs() {
        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> logArg = ArgumentCaptor.forClass(Object.class);
        Mockito.verify(logger, Mockito.times(2)).info(logMsg.capture(), logArg.capture());
        assertThat(logMsg.getAllValues().get(0), is("Initializing {} circuit breaker to OPEN state"));
        assertThat(logMsg.getAllValues().get(1), is("{} server operational, closing circuit breaker"));
        assertThat(logArg.getAllValues().get(0), is("OPA"));
        assertThat(logArg.getAllValues().get(1), is("OPA"));
    }

    /**
     * Should be at least 1 WARN logs when it cannot connect.
     *
     * @return Throwable sent to the logger
     */
    private List<Throwable> verifyWarnLogs(int count) {
        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Throwable> logEx = ArgumentCaptor.forClass(Throwable.class);
        Mockito.verify(logger, Mockito.times(count)).warn(logMsg.capture(), logEx.capture());
        assertThat(logMsg.getValue(), is("OPA circuit breaker failed to connect with server"));
        return logEx.getAllValues();
    }

    private void closeCallback(TLCircuitBreaker breaker) {
        // Nothing to do
    }
}
