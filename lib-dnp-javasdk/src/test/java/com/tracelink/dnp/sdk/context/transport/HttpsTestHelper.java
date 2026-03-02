package com.tracelink.dnp.sdk.context.transport;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.transport.rx.HttpsClientRx;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv12.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerProxy;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.transport.rx.HttpsClientRxImpl;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.JavaProxyUtils;
import io.micrometer.core.instrument.Counter;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.VertxException;
import io.vertx.core.http.RequestOptions;
import io.vertx.reactivex.core.MultiMap;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.buffer.Buffer;
import io.vertx.reactivex.core.http.HttpClient;
import io.vertx.reactivex.core.http.HttpClientRequest;
import io.vertx.reactivex.core.http.HttpClientResponse;
import org.apache.commons.lang3.StringUtils;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;

import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;

public class HttpsTestHelper {

    private static final int RESPONSE_CODE = 200;
    private static final String RESP_HEADER_VALUE = "1000";
    private static final String REASON_PHRASE = "OK";
    private static final String RAW_JSON_RESPONSE_BODY = "{\"message\":\"OK\"}";
    private static final String VERTX_EXCEPTION_MESSAGE = "Failed to connect to server foo-bar";
    private final Vertx mockedVertx;

    @SuppressWarnings("unchecked")
    public HttpsTestHelper(Vertx mockedVertx) {
        this.mockedVertx = mockedVertx;

        // Mock metrics
        PowerMockito.mockStatic(DefaultMetricRegistry.class);
        DefaultMetricRegistry mockedDefaultMetricRegistry = Mockito.mock(DefaultMetricRegistry.class,
                Mockito.withSettings().verboseLogging());

        Counter mockedCounter = Mockito.mock(Counter.class, Mockito.withSettings().verboseLogging());
        Mockito.when(mockedDefaultMetricRegistry.counter(Mockito.any(Class.class), Mockito.isA(String.class),
                Mockito.any(List.class))).thenReturn(mockedCounter);

        PowerMockito.when(DefaultMetricRegistry.instance(Mockito.any(ModuleContext.class)))
                .thenReturn(mockedDefaultMetricRegistry);
    }

    /**
     * Mock a TL HttpsClientRx, Vert.x HttpClient, and HttpClientRequest for the post() method.
     *
     * @param success       - True for successful mocked POST results, false for failure
     * @param whitelistHost - Host to whitelist (empty for no whitelist)
     * @return An object containing the mocked HttpClient, HttpClientRequest, and Vert.x HttpClient
     */
    public MockClients mockHttpsClientForPost(boolean success, String whitelistHost) {
        ConfigurationClient configurationClient = Mockito.mock(ConfigurationClient.class);
        Mockito.when(configurationClient.getValue(anyString(), any(), any()))
                .thenAnswer(inv -> inv.getArgument(1));

        EventHeaders eventHeaders = Mockito.mock(EventHeaders.class);
        Mockito.when(eventHeaders.contextualOwner()).thenReturn("test-owner");
        Headers contextHeaders = Mockito.mock(Headers.class);
        Mockito.when(contextHeaders.event()).thenReturn(eventHeaders);

        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());

        EventClientRx eventClientRx = Mockito.mock(EventClientRx.class);
        Mockito.when(eventClientRx.send(anyString(), anyString(), any(), any(Class.class)))
                .thenReturn(Single.error(new NotFoundException("Route not found")));
        TransportClientRx transportClientRx = Mockito.mock(TransportClientRx.class);
        Mockito.when(transportClientRx.events()).thenReturn(eventClientRx);

        MemcachedClientRx memcachedClientRx = Mockito.mock(MemcachedClientRx.class);
        WorldviewClientRx worldviewClientRx = Mockito.mock(WorldviewClientRx.class);
        Mockito.when(worldviewClientRx.memcached()).thenReturn(memcachedClientRx);

        DnpContextRx contextRx = Mockito.mock(DnpContextRx.class);
        Mockito.when(contextRx.configuration()).thenReturn(configurationClient);
        Mockito.when(contextRx.headers()).thenReturn(contextHeaders);
        Mockito.when(contextRx.log()).thenReturn(logger);
        Mockito.when(contextRx.transport()).thenReturn(transportClientRx);
        Mockito.when(contextRx.worldview()).thenReturn(worldviewClientRx);
        return mockHttpsClientForPost(success, whitelistHost, contextRx);
    }

    /**
     * Mock a TL HttpsClientRx, Vert.x HttpClient, and HttpClientRequest for the post() method.
     *
     * @param success       - True for successful mocked POST results, false for failure
     * @param whitelistHost - Host to whitelist (empty for no whitelist)
     * @param contextRx     - DNP ContextRx instance
     * @return An object containing the mocked HttpClient, HttpClientRequest, and Vert.x HttpClient
     */
    public MockClients mockHttpsClientForPost(boolean success,
                                              String whitelistHost,
                                              DnpContextRx contextRx) {

        MemcachedClientRx memcached;
        try {
            memcached = JavaProxyUtils.getProxyTarget(CircuitBreakerProxy.class, "target", contextRx.worldview().memcached(), MemcachedClientRx.class);
        } catch (Exception e) {
            memcached = contextRx.worldview().memcached();
        }

        if (StringUtils.isNotEmpty(whitelistHost)) {
            Mockito.when(memcached.get(anyString())).thenReturn(Maybe.just("[\"" + whitelistHost + "\"]"));
        } else {
            Mockito.when(memcached.get(anyString())).thenReturn(Maybe.empty());
        }
        Mockito.when(memcached.set(anyString(), anyInt(), anyString())).thenReturn(Single.just(true));

        HttpClientResponse mockedVertxHttpClientResponse = Mockito.mock(HttpClientResponse.class);
        MultiMap mockedVertxHeaders = Mockito.mock(MultiMap.class);
        Map.Entry<String, String> headerEntry = new AbstractMap.SimpleEntry<>("foo", "bar");
        List<Map.Entry<String, String>> headers = Collections.singletonList(headerEntry);
        Mockito.when(mockedVertxHeaders.entries()).thenReturn(headers);

        Mockito.when(mockedVertxHttpClientResponse.headers()).thenReturn(mockedVertxHeaders);
        Mockito.when(mockedVertxHttpClientResponse.getHeader(Mockito.isA(String.class))).thenReturn(RESP_HEADER_VALUE);
        Mockito.when(mockedVertxHttpClientResponse.statusCode()).thenReturn(RESPONSE_CODE);
        Mockito.when(mockedVertxHttpClientResponse.statusMessage()).thenReturn(REASON_PHRASE);
        Mockito.when(mockedVertxHttpClientResponse.rxEnd()).thenReturn(Completable.complete());

        Buffer mockedBuffer = Mockito.mock(Buffer.class);
        Mockito.when(mockedBuffer.toString()).thenReturn(RAW_JSON_RESPONSE_BODY);
        Mockito.when(mockedVertxHttpClientResponse.rxBody()).thenReturn(Single.just(mockedBuffer));

        HttpClientRequest mockedVertxHttpClientRequest = Mockito.mock(HttpClientRequest.class);

        if (success) {
            Mockito.when(mockedVertxHttpClientRequest.rxSend(anyString()))
                    .thenReturn(Single.just(mockedVertxHttpClientResponse));
        } else {
            Mockito.when(mockedVertxHttpClientRequest.rxSend(anyString()))
                    .thenReturn(Single.error(new VertxException(VERTX_EXCEPTION_MESSAGE)));
        }
        HttpClient mockedVertxHttpClient = Mockito.mock(HttpClient.class);
        Mockito.when(mockedVertxHttpClient.rxRequest(Mockito.any(RequestOptions.class)))
                .thenReturn(Single.just(mockedVertxHttpClientRequest));

        Mockito.when(mockedVertx.createHttpClient()).thenReturn(mockedVertxHttpClient);

        List<String> whitelist = new ArrayList<>();
        if (StringUtils.isNotEmpty(whitelistHost)) {
            whitelist.add(whitelistHost);
        }

        KernelConfigurationSettingsTypeDefinition mockedKernelConfig =
                Mockito.mock(KernelConfigurationSettingsTypeDefinition.class);
        Mockito.when(mockedKernelConfig.getHttpWhitelist()).thenReturn(whitelist);

        ModuleContext mockedModuleContext = Mockito.mock(ModuleContext.class);
        Mockito.when(mockedModuleContext.getKernelConfiguration()).thenReturn(mockedKernelConfig);

        ContextLogger mockedContextLogger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));

        HttpsClientRxImpl httpsClientRx = new HttpsClientRxImpl(mockedModuleContext, mockedContextLogger, mockedVertx);
        httpsClientRx.initialize(contextRx);

        return new MockClients()
                .withHttpsClientRx(httpsClientRx)
                .withHttpClient(mockedVertxHttpClient)
                .withHttpClientRequest(mockedVertxHttpClientRequest)
                .withMemcachedClientRx(memcached)
                .withModuleContext(mockedModuleContext)
                .withContextRx(contextRx);
    }

    public static class MockClients {
        private HttpsClientRx httpsClientRx;
        private HttpClient httpClient;
        private HttpClientRequest httpClientRequest;
        private MemcachedClientRx memcachedClientRx;
        private ModuleContext moduleContext;
        private DnpContextRx contextRx;

        public HttpsClientRx getHttpsClientRx() {
            return httpsClientRx;
        }

        public MockClients withHttpsClientRx(HttpsClientRx httpsClientRx) {
            this.httpsClientRx = httpsClientRx;
            return this;
        }

        public HttpClient getHttpClient() {
            return httpClient;
        }

        public MockClients withHttpClient(HttpClient httpClient) {
            this.httpClient = httpClient;
            return this;
        }

        public HttpClientRequest getHttpClientRequest() {
            return httpClientRequest;
        }

        public MockClients withHttpClientRequest(HttpClientRequest httpClientRequest) {
            this.httpClientRequest = httpClientRequest;
            return this;
        }

        public MemcachedClientRx getMemcachedClientRx() {
            return memcachedClientRx;
        }

        public MockClients withMemcachedClientRx(MemcachedClientRx memcachedClientRx) {
            this.memcachedClientRx = memcachedClientRx;
            return this;
        }

        public ModuleContext getModuleContext() {
            return moduleContext;
        }

        public MockClients withModuleContext(ModuleContext moduleContext) {
            this.moduleContext = moduleContext;
            return this;
        }

        public DnpContextRx getContextRx() {
            return contextRx;
        }

        public MockClients withContextRx(DnpContextRx contextRx) {
            this.contextRx = contextRx;
            return this;
        }
    }
}
