package com.tracelink.dnp.sdk.featureflags;

import org.junit.Test;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.junit.MatcherAssert.assertThat;

public class FeatureFlagClientImplTest {

    @Test
    public void testGetSetInstance() {
        var client = new FeatureFlagClientImpl("sdk-key", "client-key");
        FeatureFlagClientImpl.setInstance(client);
        var instance = FeatureFlagClientImpl.getInstance();
        assertThat(instance, is(client));
    }
}
