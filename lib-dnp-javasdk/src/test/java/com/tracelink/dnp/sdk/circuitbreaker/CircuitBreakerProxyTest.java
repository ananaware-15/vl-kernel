package com.tracelink.dnp.sdk.circuitbreaker;

import com.google.common.collect.Lists;
import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ResourceCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.context.worldview.TLDBClientImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxImpl;
import com.tracelink.dnp.sdk.exceptions.TLDBServerBusyException;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Utils.class, CircuitBreaker.class, VertxUtils.class, Schedulers.class, ResourceCircuitBreakerRegistry.class})
public class CircuitBreakerProxyTest {

    private final List<TLCircuitBreaker> breakersToRemove = Lists.newArrayList();
    private ContextLogger logger;
    private MetricRegistry metricRegistrySpy;

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + CircuitBreakerProxyTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        MicrometerMetricsOptions options = new MicrometerMetricsOptions();
        BackendRegistries.setupBackend(options);
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + CircuitBreakerProxyTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        TestUtils.setupVertxHttpClientSuccess();
        logger = PowerMockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));

        PowerMockito.mockStatic(Utils.class);
        PowerMockito.when(Utils.createStartUpLogger(any(Class.class), any())).thenReturn(logger);
        PowerMockito.when(Utils.createStartUpLogger(any(String.class), any())).thenReturn(logger);

        ResourceCircuitBreakerRegistry registrySpy = PowerMockito.spy(ResourceCircuitBreakerRegistry.getInstance());
        metricRegistrySpy = PowerMockito.spy(registrySpy.getMetricRegistry());
        PowerMockito.when(registrySpy.getMetricRegistry()).thenReturn(metricRegistrySpy);
        PowerMockito.mockStatic(ResourceCircuitBreakerRegistry.class);
        PowerMockito.when(ResourceCircuitBreakerRegistry.getInstance()).thenReturn(registrySpy);
    }

    @After
    public void afterEach() {
        breakersToRemove.forEach(TLCircuitBreaker::close);
        breakersToRemove.clear();
    }

    @Test
    public void testNewProxyInstance() {
        TLDBClientImpl clientImpl = PowerMockito.mock(TLDBClientImpl.class);

        TLDBClient client = CircuitBreakerProxy.newProxyInstance(clientImpl, TLDBClient.class, "wv.tldb");
        assertThat(client, is(notNullValue()));
        assertThat(client, is(instanceOf(TLDBClient.class)));
        breakersToRemove.add(getCircuitBreaker(client));

        checkDisplayName(client);
    }

    @SuppressWarnings({"unchecked"})
    @Test
    public void testProxyForRxSingleSuccess() {
        String pagingInfo = uuid();

        ReadResult readResult = PowerMockito.mock(ReadResult.class);
        PowerMockito.when(readResult.pagingInfo()).thenReturn(pagingInfo);

        WriteBatch writeBatch = PowerMockito.mock(WriteBatch.class);

        TLDBClientRxImpl clientImpl = PowerMockito.mock(TLDBClientRxImpl.class);
        PowerMockito.when(clientImpl.getOne(anyString(), any(ReadContext.class))).thenReturn(Single.just(readResult));
        PowerMockito.when(clientImpl.createWriteBatch()).thenReturn(writeBatch);

        TLDBClientRx client = CircuitBreakerProxy.newProxyInstance(clientImpl, TLDBClientRx.class, "wv.tldb");
        assertThat(client, is(notNullValue()));
        breakersToRemove.add(getCircuitBreaker(client));

        checkDisplayName(client);

        client.getOne(uuid(), ReadContext.builder().build())
                .map(res -> {
                    assertThat(res.pagingInfo(), is(pagingInfo));
                    return res;
                })
                .test()
                .assertNoErrors();

        ArgumentCaptor<String> nameCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Map<String, String>> tagsCaptor = ArgumentCaptor.forClass(Map.class);
        Mockito.verify(metricRegistrySpy).timer(nameCaptor.capture(), tagsCaptor.capture());
        assertThat(nameCaptor.getValue(), is("proxy.wv.tldb.getone"));
        Map<String, String> tags = tagsCaptor.getValue();
        assertThat(tags.size(), is(3));
        assertThat(tags.get("target"), is(clientImpl.getClass().getName()));
        assertThat(tags.get("isSuccess"), is("true"));
        assertThat(tags.get("method"), is("getOne"));

        // Verify proxy can operate as pass-through
        var batch = client.createWriteBatch();
        assertThat(batch, is(notNullValue()));
    }

    @SuppressWarnings({"unchecked"})
    @Test
    public void testProxyForRxSingleFailure() {
        TLDBServerBusyException ex = new TLDBServerBusyException("Expected");
        TLDBClientRxImpl clientImpl = PowerMockito.mock(TLDBClientRxImpl.class);
        PowerMockito.when(clientImpl.getOneLatest(anyString(), any(ReadContext.class))).thenReturn(Single.error(ex));

        TLDBClientRx client = CircuitBreakerProxy.newProxyInstance(clientImpl, TLDBClientRx.class, "wv.tldb");
        assertThat(client, is(notNullValue()));
        breakersToRemove.add(getCircuitBreaker(client));

        checkDisplayName(client);

        client.getOneLatest(uuid(), ReadContext.builder().build())
                .test()
                .assertError(TLDBServerBusyException.class);

        ArgumentCaptor<String> nameCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Map<String, String>> tagsCaptor = ArgumentCaptor.forClass(Map.class);
        Mockito.verify(metricRegistrySpy).timer(nameCaptor.capture(), tagsCaptor.capture());
        assertThat(nameCaptor.getValue(), is("proxy.wv.tldb.getonelatest"));
        Map<String, String> tags = tagsCaptor.getValue();
        assertThat(tags.size(), is(3));
        assertThat(tags.get("target"), is(clientImpl.getClass().getName()));
        assertThat(tags.get("isSuccess"), is("false"));
        assertThat(tags.get("method"), is("getOneLatest"));
    }

    private static TLCircuitBreaker getCircuitBreaker(Object target) {
        InvocationHandler handler = Proxy.getInvocationHandler(target);
        assertThat(handler, is(notNullValue()));

        return Whitebox.getInternalState(handler, "circuitBreaker", CircuitBreakerProxy.class);
    }

    private static void checkDisplayName(Object target) {
        TLCircuitBreaker circuitBreaker = getCircuitBreaker(target);
        assertThat(circuitBreaker.getDisplayName(), is("tldb"));
    }
}
