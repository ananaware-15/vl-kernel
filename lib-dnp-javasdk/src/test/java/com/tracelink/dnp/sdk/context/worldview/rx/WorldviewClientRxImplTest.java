package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.custompersister.context.WriteContext;
import com.tracelink.dnp.api.context.worldview.custompersister.result.WriteResult;
import com.tracelink.dnp.api.context.worldview.rx.ExtensibleClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerProxy;
import io.reactivex.Single;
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
import static org.mockito.ArgumentMatchers.eq;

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

        ExtensibleClientRxImpl extensibleClientRx = Mockito.spy(new ExtensibleClientRxImpl(dn));
        WriteResult writeResult = Mockito.mock(WriteResult.class);
        WriteContext writeContext = WriteContext.builder().build();

        Mockito.doReturn(Single.just(writeResult))
                .when(extensibleClientRx).upsert(eq("payload"), eq(writeContext));

        WorldviewClientRx worldviewClientRx = WorldviewClientRxImpl.builder()
                .withExtensibleClient(extensibleClientRx)
                .build();

        ExtensibleClientRx actual = worldviewClientRx.extensible("custom-type");

        assertThat(actual, is((ExtensibleClientRx) extensibleClientRx));
        Mockito.verify(extensibleClientRx).setType("custom-type");

        assertThat(actual.upsert("payload", writeContext).blockingGet(), is(writeResult));
        Mockito.verify(extensibleClientRx).upsert("payload", writeContext);
    }

}
