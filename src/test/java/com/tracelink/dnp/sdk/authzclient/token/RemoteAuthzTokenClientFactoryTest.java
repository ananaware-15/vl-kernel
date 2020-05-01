package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.utils.functional.Try;
import org.junit.Test;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import org.powermock.api.mockito.PowerMockito;

public class RemoteAuthzTokenClientFactoryTest {
    @Test
    public void GetInstance_VaultPublicKeyFailure() {
        ContextLogger logger = PowerMockito.mock(ContextLogger.class);
        DnpContextBuilder builder = PowerMockito.mock(DnpContextBuilder.class);
        PowerMockito.when(builder.getLogger()).thenReturn(logger);
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withContext(
                        new HeaderContextV2()
                                .withAuthzToken("I'm really a valid token...")
                );

        PowerMockito.when(builder.getHeader()).thenReturn(headers);

        RemoteAuthzTokenClientFactory factory = new RemoteAuthzTokenClientFactory();
        Try.of(() -> factory.getInstance(builder))
        .onSuccess(() -> { throw new RuntimeException("Test should fail"); })
        .onFailure(e -> {
            assertTrue("should be IllegalArgumentException", e instanceof  IllegalArgumentException);
            assertEquals("should contain message", "Vault Public Key not found", e.getMessage());
        });
    }
}
