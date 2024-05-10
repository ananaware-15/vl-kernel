package com.tracelink.dnp.sdk.context.transport;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.HttpsClientRx;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv7.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.transport.rx.HttpsClientRxImpl;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.VertxException;
import io.vertx.core.http.RequestOptions;
import io.vertx.reactivex.core.MultiMap;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.buffer.Buffer;
import io.vertx.reactivex.core.http.HttpClient;
import io.vertx.reactivex.core.http.HttpClientRequest;
import io.vertx.reactivex.core.http.HttpClientResponse;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.commons.lang3.tuple.Triple;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;

import java.util.AbstractMap;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;

public class HttpsTestHelper {

    private static final int RESPONSE_CODE = 200;
    private static final String RESP_HEADER_VALUE = "1000";
    private static final String REASON_PHRASE = "OK";
    private static final String RAW_JSON_RESPONSE_BODY = "{\"message\":\"OK\"}";
    private static final String VERTX_EXCEPTION_MESSAGE = "Failed to connect to server foo-bar";

    /**
     * Mock the usage of the Metric Client for HTTPS methods.
     */
    public void mockMetrics() {
//        PowerMockito.mockStatic(Timer.class);
//        Timer.Sample mockedSample = Mockito.mock(Timer.Sample.class);
//        PowerMockito.when(Timer.start()).thenReturn(mockedSample);

        PowerMockito.mockStatic(DefaultMetricRegistry.class);
        DefaultMetricRegistry mockedDefaultMetricRegistry = Mockito.mock(DefaultMetricRegistry.class,
                Mockito.withSettings().verboseLogging());

//        Timer mockedTimer = Mockito.mock(Timer.class);
//        Mockito.when(mockedDefaultMetricRegistry.timer(Mockito.any(Class.class), Mockito.isA(String.class),
//                Mockito.any(Pair.class))).thenReturn(mockedTimer);

        Counter mockedCounter = Mockito.mock(Counter.class, Mockito.withSettings().verboseLogging());
        Mockito.when(mockedDefaultMetricRegistry.counter(Mockito.any(Class.class), Mockito.isA(String.class),
                Mockito.any(List.class))).thenReturn(mockedCounter);

        PowerMockito.when(DefaultMetricRegistry.instance(Mockito.any(ModuleContext.class)))
                .thenReturn(mockedDefaultMetricRegistry);
    }

    /**
     * Mock a TL HttpsClientRx, Vert.x HttpClient and HttpClientRequest for the post() method.
     *
     * @param success - Should mocked POST return success or not
     * @return Triple containing HttpsClientRx, HttpClient and HttpClientRequest
     */
    public Triple<HttpsClientRx, HttpClient, HttpClientRequest> mockHttpsClientForPost(boolean success, Vertx mockedVertx) {
        HttpClientResponse mockedVertxHttpClientResponse = Mockito.mock(HttpClientResponse.class);
        MultiMap mockedVertxHeaders = Mockito.mock(MultiMap.class);
        Map.Entry<String, String> headerEntry = new AbstractMap.SimpleEntry<String, String>("foo", "bar");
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
            Mockito.when(mockedVertxHttpClientRequest.rxSend(Mockito.anyString()))
                    .thenReturn(Single.just(mockedVertxHttpClientResponse));
        } else {
            Mockito.when(mockedVertxHttpClientRequest.rxSend(Mockito.anyString()))
                    .thenReturn(Single.error(new VertxException(VERTX_EXCEPTION_MESSAGE)));
        }
        HttpClient mockedVertxHttpClient = Mockito.mock(HttpClient.class);
        Mockito.when(mockedVertxHttpClient.rxRequest(Mockito.any(RequestOptions.class)))
                .thenReturn(Single.just(mockedVertxHttpClientRequest));

        Mockito.when(mockedVertx.createHttpClient()).thenReturn(mockedVertxHttpClient);

        List<String> whitelist = new ArrayList<>();
        whitelist.add("hooks.slack.com");

        KernelConfigurationSettingsTypeDefinition mockedKernelConfig =
                Mockito.mock(KernelConfigurationSettingsTypeDefinition.class);
        Mockito.when(mockedKernelConfig.getHttpWhitelist()).thenReturn(whitelist);

        ModuleContext mockedModuleContext = Mockito.mock(ModuleContext.class);
        Mockito.when(mockedModuleContext.getKernelConfiguration()).thenReturn(mockedKernelConfig);

        ContextLogger mockedContextLogger = Mockito.mock(ContextLogger.class);
        HttpsClientRxImpl httpsClientRx = new HttpsClientRxImpl(mockedModuleContext, mockedContextLogger, mockedVertx);

        return Triple.of(httpsClientRx, mockedVertxHttpClient, mockedVertxHttpClientRequest);
    }
}
