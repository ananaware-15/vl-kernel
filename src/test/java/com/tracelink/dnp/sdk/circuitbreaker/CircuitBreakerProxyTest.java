package com.tracelink.dnp.sdk.circuitbreaker;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.TLDBClient;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.context.ReadContext;
import com.tracelink.dnp.api.context.worldview.tldb.request.WriteBatch;
import com.tracelink.dnp.api.context.worldview.tldb.result.ReadResult;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import com.tracelink.dnp.sdk.context.worldview.TLDBClientImpl;
import com.tracelink.dnp.sdk.context.worldview.rx.TLDBClientRxImpl;
import com.tracelink.dnp.sdk.exceptions.TLDBServerBusyException;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.Utils;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.reactivex.Single;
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
@PrepareForTest({Utils.class, CircuitBreaker.class})
public class CircuitBreakerProxyTest {

    private ContextLogger logger;
    private ModuleContext moduleContext;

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
        logger = PowerMockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));

        PowerMockito.mockStatic(Utils.class);
        PowerMockito.when(Utils.createStartUpLogger(any(Class.class), any())).thenReturn(logger);
        PowerMockito.when(Utils.createStartUpLogger(any(String.class), any())).thenReturn(logger);

        moduleContext = ModuleContext.builder()
                .withModuleName(getClass().getSimpleName())
                .withModuleType(ModuleType.JAVA.name())
                .withAppName(getClass().getName())
                .withApplicationId(uuid())
                .withManifestId(uuid())
                .withConfigMap(Maps.newHashMap())
                .build();

        var verticleMessenger = new VerticleMessenger();
        ModuleCollection.addItems(moduleContext, new CircuitBreakerRegistry(moduleContext, verticleMessenger));
    }

    @After
    public void afterEach() {
        ModuleCollection.removeAll(moduleContext);
    }

    @Test
    public void testNewProxyInstance() {
        TLDBClientImpl clientImpl = PowerMockito.mock(TLDBClientImpl.class);

        TLDBClient client = CircuitBreakerProxy.newProxyInstance(clientImpl, TLDBClient.class, moduleContext);
        assertThat(client, is(notNullValue()));
        assertThat(client, is(instanceOf(TLDBClient.class)));

        checkDisplayName(client);
    }

    @Test
    public void testProxyForRxSingleSuccess() {
        String pagingInfo = uuid();

        ReadResult readResult = PowerMockito.mock(ReadResult.class);
        PowerMockito.when(readResult.pagingInfo()).thenReturn(pagingInfo);

        WriteBatch writeBatch = PowerMockito.mock(WriteBatch.class);

        TLDBClientRxImpl clientImpl = PowerMockito.mock(TLDBClientRxImpl.class);
        PowerMockito.when(clientImpl.getOne(anyString(), any(ReadContext.class))).thenReturn(Single.just(readResult));
        PowerMockito.when(clientImpl.createWriteBatch()).thenReturn(writeBatch);

        TLDBClientRx client = CircuitBreakerProxy.newProxyInstance(clientImpl, TLDBClientRx.class, moduleContext);
        assertThat(client, is(notNullValue()));

        checkDisplayName(client);

        client.getOne(uuid(), ReadContext.builder().build())
                .map(res -> {
                    assertThat(res.pagingInfo(), is(pagingInfo));
                    return res;
                })
                .test()
                .assertNoErrors();

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> arg0Captor = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> arg1Captor = ArgumentCaptor.forClass(Object.class);
        Mockito.verify(logger).trace(msgCaptor.capture(), arg0Captor.capture(), arg1Captor.capture());

        assertThat(msgCaptor.getValue(), is("Invoking {} proxy for method {}"));
        assertThat(arg0Captor.getValue(), is("TLDB"));
        assertThat(arg1Captor.getValue(), is("getOne"));

        // Verify proxy can operate as pass-through
        var batch = client.createWriteBatch();
        assertThat(batch, is(notNullValue()));
    }

    @SuppressWarnings("deprecation")
    @Test
    public void testProxyForRxSingleFailure() {
        TLDBServerBusyException ex = new TLDBServerBusyException("Expected");
        TLDBClientRxImpl clientImpl = PowerMockito.mock(TLDBClientRxImpl.class);
        PowerMockito.when(clientImpl.getOneLatest(anyString(), any(ReadContext.class))).thenReturn(Single.error(ex));

        TLDBClientRx client = CircuitBreakerProxy.newProxyInstance(clientImpl, TLDBClientRx.class, moduleContext);
        assertThat(client, is(notNullValue()));

        checkDisplayName(client);

        client.getOneLatest(uuid(), ReadContext.builder().build())
                .test()
                .assertError(TLDBServerBusyException.class);

        ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> arg0Captor = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> arg1Captor = ArgumentCaptor.forClass(Object.class);
        Mockito.verify(logger).trace(msgCaptor.capture(), arg0Captor.capture(), arg1Captor.capture());

        assertThat(msgCaptor.getValue(), is("Invoking {} proxy for method {}"));
        assertThat(arg0Captor.getValue(), is("TLDB"));
        assertThat(arg1Captor.getValue(), is("getOneLatest"));
    }

    private void checkDisplayName(Object target) {
        InvocationHandler handler = Proxy.getInvocationHandler(target);
        assertThat(handler, is(notNullValue()));

        String displayName = Whitebox.getInternalState(handler, "displayName", CircuitBreakerProxy.class);
        assertThat(displayName, is("TLDB"));
    }
}
