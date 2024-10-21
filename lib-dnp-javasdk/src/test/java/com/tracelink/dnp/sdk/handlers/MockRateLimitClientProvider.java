package com.tracelink.dnp.sdk.handlers;

import com.google.auto.service.AutoService;
import com.tracelink.ratelimit.RateLimitClient;
import com.tracelink.ratelimit.RateLimitClientProvider;
import com.tracelink.ratelimit.config.RateLimitConfigClient;
import io.reactivex.Completable;
import org.mockito.Mockito;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;

@SuppressWarnings("unused")
@AutoService(RateLimitClientProvider.class)
public class MockRateLimitClientProvider implements RateLimitClientProvider {

    private static RateLimitConfigClient rateLimitConfigClient;
    private static RateLimitClient rateLimitClient;

    public MockRateLimitClientProvider() {
        // Setup default no-op rate limit client
        RateLimitClient client = Mockito.mock(RateLimitClient.class);
        Mockito.when(client.tryConsume(any(), anyString(), anyString(), anyString()))
                .thenReturn(Completable.complete());
        Mockito.when(client.tryConsumeAll(any(), anyString(), anyString(), anyString()))
                .thenReturn(Completable.complete());
        setRateLimitClient(client);
    }

    public static void setRateLimitConfigClient(RateLimitConfigClient client) {
        rateLimitConfigClient = client;
    }

    public static void setRateLimitClient(RateLimitClient client) {
        rateLimitClient = client;
    }

    @Override
    public RateLimitConfigClient getConfigClient() {
        return rateLimitConfigClient;
    }

    @Override
    public RateLimitClient getClient() {
        return rateLimitClient;
    }
}
