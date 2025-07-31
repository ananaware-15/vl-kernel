package com.tracelink.dnp.sdk.featureflags;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureFlagClientProvider;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

public class LocalClientProviderTest {

    private FeatureFlagClientProvider provider;

    @Before
    public void beforeEach() {
        provider = new LocalClientProvider();
    }

    @Test
    public void testCreateRx() {
        provider.createRx(Mockito.mock(DnpContextRx.class))
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof LocalFeatureFlagClient);
    }

    @Test
    public void testCreate() {
        provider.create(Mockito.mock(DnpContext.class)).toSingle()
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof LocalFeatureFlagClient);
    }
}
