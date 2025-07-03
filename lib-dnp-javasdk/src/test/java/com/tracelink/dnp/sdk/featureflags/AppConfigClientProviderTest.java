package com.tracelink.dnp.sdk.featureflags;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureFlagClientProvider;
import org.junit.Test;
import org.mockito.Mockito;

public class AppConfigClientProviderTest {
    private final FeatureFlagClientProvider provider = new AppConfigClientProvider();

    @Test
    public void testCreateRx() {
        DnpContextRx context = Mockito.mock(DnpContextRx.class);
        provider.createRx(context)
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof AppConfigFeatureFlagClient);
    }

    @Test
    public void testCreate() {
        DnpContext context = Mockito.mock(DnpContext.class);
        provider.create(context).toSingle()
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof AppConfigFeatureFlagClient);
    }
}
