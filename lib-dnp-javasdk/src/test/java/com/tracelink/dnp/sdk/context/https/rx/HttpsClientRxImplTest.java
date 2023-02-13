package com.tracelink.dnp.sdk.context.https.rx;

import com.tracelink.dnp.api.context.https.HttpResponseEntity;
import com.tracelink.dnp.api.context.https.rx.HttpsClientRx;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Single;
import io.vertx.core.http.RequestOptions;
import io.vertx.reactivex.core.MultiMap;
import io.vertx.reactivex.core.buffer.Buffer;
import io.vertx.reactivex.core.http.HttpClient;
import io.vertx.reactivex.core.http.HttpClientRequest;
import io.vertx.reactivex.core.http.HttpClientResponse;
import junit.framework.TestCase;
import org.apache.commons.lang3.tuple.Pair;
import org.hamcrest.Matchers;
import org.junit.Assert;
import org.junit.runner.RunWith;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.util.AbstractMap;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "sun.security.ssl.*"})
@PrepareForTest({DefaultMetricRegistry.class, Timer.class})
public class HttpsClientRxImplTest extends TestCase {

    private ModuleContext mockedModuleContext;
    private ContextLogger mockedContextLogger;
    private HttpClient mockedVertxHttpClient;

    private static final int RESPONSE_CODE = 200;
    private static final String HEADER_VALUE = "1000";
    private static final String REASON_PHRASE = "OK";
    private static final String RAW_JSON_RESPONSE_BODY = "{\"message\":\"OK\"}";

    private HttpsClientRx mockHttpsClientForPost(boolean success) {
        mockedModuleContext = Mockito.mock(ModuleContext.class);
        mockedContextLogger = Mockito.mock(ContextLogger.class);
        HttpsClientRxImpl httpsClientRx = new HttpsClientRxImpl(mockedModuleContext, mockedContextLogger);

        HttpClientResponse mockedVertxHttpClientResponse = Mockito.mock(HttpClientResponse.class);
        MultiMap mockedVertxHeaders = Mockito.mock(MultiMap.class);
        Map.Entry<String, String> headerEntry = new AbstractMap.SimpleEntry<String, String>("foo", "bar");
        List<Map.Entry<String, String>> headers = Collections.singletonList(headerEntry);
        Mockito.when(mockedVertxHeaders.entries()).thenReturn(headers);

        Mockito.when(mockedVertxHttpClientResponse.headers()).thenReturn(mockedVertxHeaders);
        Mockito.when(mockedVertxHttpClientResponse.getHeader(Mockito.isA(String.class))).thenReturn(HEADER_VALUE);
        Mockito.when(mockedVertxHttpClientResponse.statusCode()).thenReturn(RESPONSE_CODE);
        Mockito.when(mockedVertxHttpClientResponse.statusMessage()).thenReturn(REASON_PHRASE);

        Buffer mockedBuffer = Mockito.mock(Buffer.class);
        Mockito.when(mockedBuffer.toString()).thenReturn(RAW_JSON_RESPONSE_BODY);
        Mockito.when(mockedVertxHttpClientResponse.rxBody()).thenReturn(Single.just(mockedBuffer));

        HttpClientRequest mockedVertxHttpClientRequest = Mockito.mock(HttpClientRequest.class);
        Mockito.when(mockedVertxHttpClientRequest.rxSend(Mockito.isA(String.class)))
                .thenReturn(Single.just(mockedVertxHttpClientResponse));

        mockedVertxHttpClient = Mockito.mock(HttpClient.class);
        Mockito.when(mockedVertxHttpClient
                .rxRequest(Mockito.any(), Mockito.isA(String.class), Mockito.isA(String.class)))
                .thenReturn(Single.just(mockedVertxHttpClientRequest));
        Mockito.when(mockedVertxHttpClient.rxRequest(Mockito.any(RequestOptions.class)))
                .thenReturn(Single.just(mockedVertxHttpClientRequest));

        httpsClientRx.initialize(mockedVertxHttpClient).subscribe();
        return httpsClientRx;
    }

    private void mockMetrics() {
        PowerMockito.mockStatic(Timer.class);
        Timer.Sample mockedSample = Mockito.mock(Timer.Sample.class);
        PowerMockito.when(Timer.start()).thenReturn(mockedSample);
        PowerMockito.mockStatic(DefaultMetricRegistry.class);
        DefaultMetricRegistry mockedDefaultMetricRegistry = Mockito.mock(DefaultMetricRegistry.class);
        Timer mockedTimer = Mockito.mock(Timer.class);
        Mockito.when(mockedDefaultMetricRegistry.timer(Mockito.any(Class.class), Mockito.isA(String.class), Mockito.any(Pair.class)))
                .thenReturn(mockedTimer);
        PowerMockito.when(DefaultMetricRegistry.instance(Mockito.any(ModuleContext.class)))
                .thenReturn(mockedDefaultMetricRegistry);
    }

    public void testPost_Success() throws InterruptedException {
        mockMetrics();
        HttpsClientRx httpsClientRx = mockHttpsClientForPost(true);

        JsonObject data = new JsonObject().put("testData", "data");
        httpsClientRx.post("tracelink.com", "browse", data)
                .doOnSuccess(res -> {
                    Assert.assertThat(res.getStatusCode(), Matchers.is(RESPONSE_CODE));
                    Assert.assertThat(res.getReasonPhrase(), Matchers.is(REASON_PHRASE));
                    HttpResponseEntity entity = res.getEntity();
                    Assert.assertThat(entity.getContentLength(), Matchers.is(Integer.valueOf(HEADER_VALUE)));
                    Assert.assertThat(entity.getContentType(), Matchers.is(HEADER_VALUE));
                    Assert.assertThat(entity.getRawContent(), Matchers.is(RAW_JSON_RESPONSE_BODY));
                    Assert.assertThat(entity.getJsonContent(),
                            Matchers.is(JsonObject.fromJson(RAW_JSON_RESPONSE_BODY).orElse(new JsonObject())));
                })
                .doOnError(ex -> {
                    System.out.println("Failed to POST request: " + ex.getMessage());
                    Assert.fail();
                })
                .test()
                .assertNoErrors()
                .await(5000, TimeUnit.MILLISECONDS);
    }

    public void testPost_Failure() {

    }

    public void testPostWithHeaders() {

    }
}