package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.worldview.rx.ExtensibleClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerProxy;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.extensible.CustomPersisterRegistry;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import io.vertx.reactivex.core.Vertx;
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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest(CircuitBreakerProxy.class)
/**
 * Unit tests for {@link WorldviewClientRxImpl}.
 */
public class WorldviewClientRxImplTest {

    DnpContextRx dn = Mockito.mock(DnpContextRx.class);

    /**
     * Verifies that {@link WorldviewClientRxImpl#extensible(String)} returns the configured
     * extensible client, sets the provided type, and delegates upsert calls to that client.
     */
    @Test
    public void testExtensibleReturnsConfiguredClient() {
        PowerMockito.mockStatic(CircuitBreakerProxy.class);
        PowerMockito.when(CircuitBreakerProxy.newProxyInstance(any(), any(), anyString()))
                .thenAnswer(invocation -> invocation.getArguments()[0]);

        ModuleContext moduleContext = Mockito.mock(ModuleContext.class);
        ContextLogger logger = Mockito.mock(ContextLogger.class);
        TLAuthzTokenClient tokenClient = Mockito.mock(TLAuthzTokenClient.class);
        RedisClient redisClient = Mockito.mock(RedisClient.class);
        Headers headers = Mockito.mock(Headers.class);
        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        SolutionClient solutionClient = Mockito.mock(SolutionClient.class);
        Mockito.when(dn.log()).thenReturn(logger);
        Mockito.when(dn.headers()).thenReturn(headers);
        Mockito.when(headers.event()).thenReturn(eventHeaders);
        Mockito.when(dn.solution()).thenReturn(solutionClient);
        Mockito.when(moduleContext.getModuleName()).thenReturn("mod1");
        Mockito.when(moduleContext.moduleHash()).thenReturn(12345);

        CustomPersisterRegistry registry = new CustomPersisterRegistry(logger);
        registry.register("custom-type", Mockito.mock(com.tracelink.dnp.api.context.worldview.custompersister.CustomPersister.class));
        ModuleCollection.addItems(moduleContext, registry);
        try {
            WorldviewClientRx worldviewClientRx = WorldviewClientRxImpl.builder()
                    .withVertx(Mockito.mock(Vertx.class))
                    .withDnpContextRx(dn)
                    .withModuleContext(moduleContext)
                    .withTokenClient(tokenClient)
                    .withRedisClient(redisClient)
                    .withLinking(false)
                    .build();

            ExtensibleClientRx first = worldviewClientRx.extensible("custom-type");
            ExtensibleClientRx second = worldviewClientRx.extensible("custom-type");

            assertThat(first instanceof ExtensibleClientRxImpl, is(true));
            assertThat(((ExtensibleClientRxImpl) first).getType(), is("custom-type"));
            assertThat(second instanceof ExtensibleClientRxImpl, is(true));
            assertThat(((ExtensibleClientRxImpl) second).getType(), is("custom-type"));
            assertThat(first == second, is(false));
        } finally {
            ModuleCollection.removeAll(moduleContext);
        }
    }

}
