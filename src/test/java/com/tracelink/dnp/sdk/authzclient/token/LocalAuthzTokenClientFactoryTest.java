package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import org.apache.commons.lang3.StringUtils;
import org.junit.Test;
import org.powermock.api.mockito.PowerMockito;

import static org.junit.Assert.assertTrue;

public class LocalAuthzTokenClientFactoryTest {
    @Test
    public void GetInstance_Valid() {
        ContextLogger logger = PowerMockito.mock(ContextLogger.class);

        LocalAuthzTokenClientFactory factory = new LocalAuthzTokenClientFactory();
        TLAuthzTokenClient client = factory.getInstance(logger);

        assertTrue(StringUtils.isNotEmpty(client.getUserId()));
        assertTrue(StringUtils.isNotEmpty(client.getUserEmail()));
        assertTrue(StringUtils.isNotEmpty(client.getNetworkNodeId()));
    }
}
