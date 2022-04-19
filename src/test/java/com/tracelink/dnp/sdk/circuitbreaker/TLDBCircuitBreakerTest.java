package com.tracelink.dnp.sdk.circuitbreaker;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxImpl;
import com.tracelink.dnp.sdk.exceptions.TLDBServerBusyException;
import com.tracelink.dnp.sdk.utils.Utils;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.github.resilience4j.circuitbreaker.CircuitBreakerConfig;
import io.reactivex.Single;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.backends.BackendRegistries;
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

import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

import static com.tracelink.dnp.sdk.utils.TestUtils.getCallerMethodName;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Utils.class, CircuitBreaker.class})
public class TLDBCircuitBreakerTest {

    private ContextLogger logger;

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + TLDBCircuitBreakerTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        MicrometerMetricsOptions options = new MicrometerMetricsOptions();
        BackendRegistries.setupBackend(options);
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + TLDBCircuitBreakerTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        logger = PowerMockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));

        PowerMockito.mockStatic(Utils.class);
        PowerMockito.when(Utils.createStartUpLogger(any(Class.class), any())).thenReturn(logger);
    }

    @Test
    public void testNewProxyInstance() {
        String pagingInfo = uuid();

        ReadResult readResult = PowerMockito.mock(ReadResult.class);
        PowerMockito.when(readResult.pagingInfo()).thenReturn(pagingInfo);

        TLDBClientRxImpl clientImpl = PowerMockito.mock(TLDBClientRxImpl.class);
        PowerMockito.when(clientImpl.getOne(anyString(), any(ReadContext.class))).thenReturn(Single.just(readResult));

        ModuleContext moduleContext = generateModuleContext(Maps.newHashMap());
        TLDBClientRx client = TLDBCircuitBreaker.newProxyInstance(clientImpl, moduleContext);
        assertThat(client, is(notNullValue()));

        client.getOne(uuid(), ReadContext.builder().build())
                .map(res -> {
                    assertThat(res.pagingInfo(), is(pagingInfo));
                    return res;
                })
                .test()
                .assertNoErrors();

        ArgumentCaptor<String> captor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(logger, Mockito.times(2)).info(captor.capture());

        List<String> msgs = captor.getAllValues();
        assertThat(msgs.get(0), is("Invoking proxy for method getOne"));
        assertThat(msgs.get(1), is("Proxy Single success"));
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testNewProxyInstanceWithConfig() {
        TLDBServerBusyException ex = new TLDBServerBusyException("Expected");
        TLDBClientRxImpl clientImpl = PowerMockito.mock(TLDBClientRxImpl.class);
        PowerMockito.when(clientImpl.getOneLatest(anyString(), any(ReadContext.class))).thenReturn(Single.error(ex));

        String className = clientImpl.getClass().getName();
        float rateThreshold = 100.0F;
        int numCalls = 1;
        Map<String, Object> config = Map.of(
                className, Map.of(
                        "failureRateThreshold", rateThreshold,
                        "slowCallRateThreshold", rateThreshold,
                        "minimumNumberOfCalls", numCalls));

        PowerMockito.mockStatic(CircuitBreaker.class);
        PowerMockito.when(CircuitBreaker.of(anyString(), any(CircuitBreakerConfig.class))).then(inv -> {
            String name = inv.getArgument(0);
            assertThat(name, is(className));

            CircuitBreakerConfig cfg = inv.getArgument(1);
            assertThat(cfg.getFailureRateThreshold(), is(rateThreshold));
            assertThat(cfg.getMinimumNumberOfCalls(), is(numCalls));

            Predicate<Throwable> exceptionPredicate = cfg.getRecordExceptionPredicate();
            assertThat(exceptionPredicate.test(new TLDBServerBusyException("")), is(true));
            assertThat(exceptionPredicate.test(new IllegalArgumentException("")), is(false));

            return inv.callRealMethod();
        });

        ModuleContext moduleContext = generateModuleContext(config);
        TLDBClientRx client = TLDBCircuitBreaker.newProxyInstance(clientImpl, moduleContext);
        assertThat(client, is(notNullValue()));

        client.getOneLatest(uuid(), ReadContext.builder().build())
                .test()
                .assertError(TLDBServerBusyException.class);

        ArgumentCaptor<String> infoCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<String> errorCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Throwable> exCaptor = ArgumentCaptor.forClass(Throwable.class);
        Mockito.verify(logger).info(infoCaptor.capture());
        Mockito.verify(logger).error(errorCaptor.capture(), exCaptor.capture());

        assertThat(infoCaptor.getValue(), is("Invoking proxy for method getOneLatest"));
        assertThat(errorCaptor.getValue(), is("Proxy Single error"));
        assertThat(exCaptor.getValue(), is(ex));
    }

    private ModuleContext generateModuleContext(Map<String, Object> config) {
        return ModuleContext.builder()
                .withModuleName(getCallerMethodName(2))
                .withModuleType(ModuleType.JAVA.name())
                .withAppName(getClass().getSimpleName())
                .withApplicationId(uuid())
                .withManifestId(uuid())
                .withConfigMap(config)
                .build();
    }
}
