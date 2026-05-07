package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.custompersister.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.rx.ExtensibleClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerProxy;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.sameInstance;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest(CircuitBreakerProxy.class)
public class WorldviewClientRxImplTest {

    DnpContextRx dn = Mockito.mock(DnpContextRx.class);

    @Test
    public void testExtensibleCachesClientPerType() {
        PowerMockito.mockStatic(CircuitBreakerProxy.class);
        PowerMockito.when(CircuitBreakerProxy.newProxyInstance(any(), any(), anyString()))
                .thenAnswer(invocation -> invocation.getArguments()[0]);
        ContextLogger contextLogger = Mockito.mock(ContextLogger.class);
        Mockito.when(dn.log()).thenReturn(contextLogger);

        ExtensibleClientRxImpl extensibleClientRx = Mockito.spy(new ExtensibleClientRxImpl(dn,null));
        WorldviewClientRx worldviewClientRx = WorldviewClientRxImpl.builder()
                .withExtensibleClient(extensibleClientRx)
                .build();

        ExtensibleClientRx ordersClientFirst = worldviewClientRx.extensible("orders");
        ExtensibleClientRx ordersClientSecond = worldviewClientRx.extensible("orders");
        ExtensibleClientRx shipmentsClient = worldviewClientRx.extensible("shipments");

        assertThat(ordersClientFirst, is(sameInstance(ordersClientSecond)));
        assertThat(shipmentsClient, is(not(sameInstance(ordersClientFirst))));
    }

    @Test
    public void testExtensibleClientPreservesTypeAcrossCalls() {
        PowerMockito.mockStatic(CircuitBreakerProxy.class);
        PowerMockito.when(CircuitBreakerProxy.newProxyInstance(any(), any(), anyString()))
                .thenAnswer(invocation -> invocation.getArguments()[0]);

        ContextLogger contextLogger = Mockito.mock(ContextLogger.class);
        Mockito.when(dn.log()).thenReturn(contextLogger);

        ExtensibleClientRxImpl extensibleClientRx = Mockito.spy(new ExtensibleClientRxImpl(dn,null));
        WriteContext writeContext = WriteContext.builder().build();

        WorldviewClientRx worldviewClientRx = WorldviewClientRxImpl.builder()
                .withExtensibleClient(extensibleClientRx)
                .build();

        ExtensibleClientRx ordersClient = worldviewClientRx.extensible("orders");
        ExtensibleClientRx shipmentsClient = worldviewClientRx.extensible("shipments");
        worldviewClientRx.extensible("orders");

        assertThat(((ExtensibleClientRxImpl) ordersClient).getType(), is("orders"));
        assertThat(((ExtensibleClientRxImpl) shipmentsClient).getType(), is("shipments"));
        assertThat(ordersClient.upsert("payload", writeContext).blockingGet(), is(notNullValue()));
        Mockito.verify(contextLogger).info("ExtensibleClient upsert request called  for type: orders");
    }

}
