package com.tracelink.dnp.sdk.authzclient.token;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.utils.functional.Try;
import org.junit.Test;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertTrue;

import org.powermock.api.mockito.PowerMockito;

public class RemoteAuthzTokenClientFactoryTest {
    @Test
    public void GetInstance_VaultPublicKeyFailure() {
        ContextLogger logger = PowerMockito.mock(ContextLogger.class);

        RemoteAuthzTokenClientFactory factory = new RemoteAuthzTokenClientFactory();
        Try.of(() -> factory.getInstance(logger, "I'm really a valid token..."))
        .onSuccess(() -> { throw new RuntimeException("Test should fail"); })
        .onFailure(e -> {
            assertTrue("should be IllegalArgumentException", e instanceof  IllegalArgumentException);
            assertEquals("should contain message", "Vault Public Key not found", e.getMessage());
        });
    }
}
