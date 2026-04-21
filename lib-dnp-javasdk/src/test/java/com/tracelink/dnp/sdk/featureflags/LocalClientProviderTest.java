package com.tracelink.dnp.sdk.featureflags;

import com.tracelink.dnp.featureflags.FeatureFlagClientProvider;
import org.junit.Before;
import org.junit.Test;

public class LocalClientProviderTest {

    private FeatureFlagClientProvider provider;

    @Before
    public void beforeEach() {
        provider = new LocalClientProvider();
    }

    @Test
    public void testCreateRx() {
        provider.createRx()
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof LocalFeatureFlagClient);
    }

    @Test
    public void testCreate() {
        provider.create().toSingle()
                .test()
                .assertNoErrors()
                .assertValue(client -> client instanceof LocalFeatureFlagClient);
    }
}
