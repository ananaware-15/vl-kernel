package com.tracelink.dnp.sdk.featureflags;

import com.tracelink.dnp.featureflags.FeatureFlagClientProvider;
import org.junit.Test;

public class AppConfigClientProviderTest {
    private final FeatureFlagClientProvider provider = new AppConfigClientProvider();

    @Test
    public void testCreateRx() {
        provider.createRx()
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof AppConfigFeatureFlagClient);
    }

    @Test
    public void testCreate() {
        provider.create().toSingle()
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof AppConfigFeatureFlagClient);
    }
}
