package com.tracelink.dnp.sdk.context.transport.rx;

import com.tracelink.dnp.api.context.transport.HttpResponseEntity;
import com.tracelink.dnp.api.context.transport.rx.HttpsClientRx;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.transport.HttpsTestHelper;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.micrometer.core.instrument.Timer;
import io.vertx.core.VertxException;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.RequestOptions;
import io.vertx.reactivex.core.http.HttpClient;
import io.vertx.reactivex.core.http.HttpClientRequest;
import org.apache.commons.lang3.tuple.Triple;
import org.hamcrest.Matchers;
import org.junit.Assert;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;

import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.TimeUnit;

@RunWith(PowerMockRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*",
        "javax.management.*", "sun.security.ssl.*"})
//@PrepareForTest({DefaultMetricRegistry.class, Timer.class})
@PrepareForTest({DefaultMetricRegistry.class})
public class HttpsClientRxImplTest extends ContextTestHelper {

    private static final int RESPONSE_CODE = 200;
    private static final String HOST = "hooks.slack.com";
    private static final String NON_WHITELISTED_HOST = "google.com";
    private static final String PATH = "/browse";
    private static final String REQ_CUSTOM_HEADER_KEY = "Authorization";
    private static final String REQ_CUSTOM_HEADER_VALUE = "Bearer XYZ";
    private static final String RESP_HEADER_VALUE = "1000";
    private static final String REASON_PHRASE = "OK";
    private static final String RAW_JSON_RESPONSE_BODY = "{\"message\":\"OK\"}";
    private static final String VERTX_EXCEPTION_MESSAGE = "Failed to connect to server foo-bar";
    private static final JsonObject DATA = new JsonObject().put("testData", "data");

    @Test
    public void testPostSuccess() throws InterruptedException {
        HttpsTestHelper httpsTestHelper = new HttpsTestHelper();
        httpsTestHelper.mockMetrics();
        Triple<HttpsClientRx, HttpClient, HttpClientRequest> clientTriple =
                httpsTestHelper.mockHttpsClientForPost(true, vertx);
        HttpsClientRx httpsClientRx = clientTriple.getLeft();

        httpsClientRx.post(HOST, PATH, DATA)
                .doOnSuccess(res -> {
                    // Ensure response is correct
                    Assert.assertThat(res.getStatusCode(), Matchers.is(RESPONSE_CODE));
                    Assert.assertThat(res.getReasonPhrase(), Matchers.is(REASON_PHRASE));
                    HttpResponseEntity entity = res.getEntity();
                    Assert.assertThat(entity.getContentLength(), Matchers.is(Integer.valueOf(RESP_HEADER_VALUE)));
                    Assert.assertThat(entity.getContentType(), Matchers.is(RESP_HEADER_VALUE));
                    Assert.assertThat(entity.getRawContent(), Matchers.is(RAW_JSON_RESPONSE_BODY));
                    Assert.assertThat(entity.getJsonContent(),
                            Matchers.is(JsonObject.fromJson(RAW_JSON_RESPONSE_BODY).orElse(new JsonObject())));

                    // Ensure Vert.x HTTP APIs are called with correct arguments
                    ArgumentCaptor<RequestOptions> requestOptionsCaptor = ArgumentCaptor.forClass(RequestOptions.class);
                    ArgumentCaptor<String> reqBodyCaptor = ArgumentCaptor.forClass(String.class);

                    HttpClient mockedHttpClient = clientTriple.getMiddle();
                    HttpClientRequest mockedHttpClientRequest = clientTriple.getRight();

                    Mockito.verify(mockedHttpClient).rxRequest(requestOptionsCaptor.capture());
                    RequestOptions requestOptions = requestOptionsCaptor.getValue();

                    Assert.assertThat(requestOptions.getMethod(), Matchers.is(HttpMethod.POST));
                    Assert.assertThat(requestOptions.getHost(), Matchers.is(HOST));
                    Assert.assertThat(requestOptions.getURI(), Matchers.is(PATH));
                    Assert.assertThat(requestOptions.isSsl(), Matchers.is(true));
                    Assert.assertThat(requestOptions.getPort(), Matchers.is(HttpsClientRxImpl.HTTPS_STANDARD_PORT));

                    Mockito.verify(mockedHttpClientRequest).rxSend(reqBodyCaptor.capture());
                    Assert.assertThat(reqBodyCaptor.getValue(), Matchers.is(DATA.toString()));
                })
                .doOnError(ex -> {
                    System.out.println("Failed to POST request: " + ex.getMessage());
                    ex.printStackTrace();
                    Assert.fail();
                })
                .test()
                .assertValue(resp -> { // ensure client is closed at the end
                    Mockito.verify(clientTriple.getMiddle()).close();
                    return true;
                })
                .assertNoErrors()
                .await(5000, TimeUnit.MILLISECONDS);
    }

    @Test
    public void testPostSuccess_CustomHeaders() throws InterruptedException {
        HttpsTestHelper httpsTestHelper = new HttpsTestHelper();
        httpsTestHelper.mockMetrics();
        Triple<HttpsClientRx, HttpClient, HttpClientRequest> clientTriple =
                httpsTestHelper.mockHttpsClientForPost(true, vertx);
        HttpsClientRx httpsClientRx = clientTriple.getLeft();

        Map<String, Object> customHeaders = new HashMap<>();
        customHeaders.put(REQ_CUSTOM_HEADER_KEY, REQ_CUSTOM_HEADER_VALUE);
        httpsClientRx.post(HOST, PATH, DATA, customHeaders)
                .doOnSuccess(res -> {
                    // Ensure response is correct
                    Assert.assertThat(res.getStatusCode(), Matchers.is(RESPONSE_CODE));
                    Assert.assertThat(res.getReasonPhrase(), Matchers.is(REASON_PHRASE));
                    HttpResponseEntity entity = res.getEntity();
                    Assert.assertThat(entity.getContentLength(), Matchers.is(Integer.valueOf(RESP_HEADER_VALUE)));
                    Assert.assertThat(entity.getContentType(), Matchers.is(RESP_HEADER_VALUE));
                    Assert.assertThat(entity.getRawContent(), Matchers.is(RAW_JSON_RESPONSE_BODY));
                    Assert.assertThat(entity.getJsonContent(),
                            Matchers.is(JsonObject.fromJson(RAW_JSON_RESPONSE_BODY).orElse(new JsonObject())));

                    // Ensure Vert.x HTTP APIs are called with correct arguments
                    ArgumentCaptor<RequestOptions> requestOptionsCaptor = ArgumentCaptor.forClass(RequestOptions.class);
                    ArgumentCaptor<String> reqBodyCaptor = ArgumentCaptor.forClass(String.class);

                    HttpClient mockedHttpClient = clientTriple.getMiddle();
                    HttpClientRequest mockedHttpClientRequest = clientTriple.getRight();

                    Mockito.verify(mockedHttpClient).rxRequest(requestOptionsCaptor.capture());
                    RequestOptions requestOptions = requestOptionsCaptor.getValue();

                    Assert.assertThat(requestOptions.getMethod(), Matchers.is(HttpMethod.POST));
                    Assert.assertThat(requestOptions.getHost(), Matchers.is(HOST));
                    Assert.assertThat(requestOptions.getURI(), Matchers.is(PATH));
                    Assert.assertThat(requestOptions.isSsl(), Matchers.is(true));
                    Assert.assertThat(requestOptions.getPort(), Matchers.is(HttpsClientRxImpl.HTTPS_STANDARD_PORT));

                    io.vertx.core.MultiMap capturedCustomHeaders = requestOptions.getHeaders();
                    var header = capturedCustomHeaders.get(REQ_CUSTOM_HEADER_KEY);
                    Assert.assertThat(header, Matchers.notNullValue());
                    Assert.assertThat(header, Matchers.is(REQ_CUSTOM_HEADER_VALUE));

                    Mockito.verify(mockedHttpClientRequest).rxSend(reqBodyCaptor.capture());
                    Assert.assertThat(reqBodyCaptor.getValue(), Matchers.is(DATA.toString()));
                })
                .doOnError(ex -> {
                    System.out.println("Failed to POST request: " + ex.getMessage());
                    Assert.fail();
                })
                .test()
                .assertValue(resp -> { // ensure client is closed at the end
                    Mockito.verify(clientTriple.getMiddle()).close();
                    return true;
                })
                .assertNoErrors()
                .await(5000, TimeUnit.MILLISECONDS);
    }

    @Test
    public void testPostFailure_ServerError() throws InterruptedException {
        HttpsTestHelper httpsTestHelper = new HttpsTestHelper();
        httpsTestHelper.mockMetrics();
        Triple<HttpsClientRx, HttpClient, HttpClientRequest> clientTriple =
                httpsTestHelper.mockHttpsClientForPost(false, vertx);
        HttpsClientRx httpsClientRx = clientTriple.getLeft();

        httpsClientRx.post(HOST, PATH, DATA)
                .doOnSuccess(res -> {
                    System.out.println("POST request wrongly succeeded.");
                    Assert.fail();
                })
                .doOnError(ex -> {
                    // Ensure correct exception is thrown
                    System.out.println("Failed to POST request: " + ex.getMessage());
                    Assert.assertThat(ex, Matchers.instanceOf(VertxException.class));
                    Assert.assertThat(ex.getMessage(), Matchers.is(VERTX_EXCEPTION_MESSAGE));
                })
                .test()
                .assertError(ex -> { // ensure client is closed at the end, even on error
                    Mockito.verify(clientTriple.getMiddle()).close();
                    return true;
                })
                .await(5000, TimeUnit.MILLISECONDS);
    }

    @Test
    public void testPostFailure_HostNotWhitelisted() throws InterruptedException {
        HttpsTestHelper httpsTestHelper = new HttpsTestHelper();
        httpsTestHelper.mockMetrics();
        Triple<HttpsClientRx, HttpClient, HttpClientRequest> clientTriple =
                httpsTestHelper.mockHttpsClientForPost(true, vertx);
        HttpsClientRx httpsClientRx = clientTriple.getLeft();

        httpsClientRx.post(NON_WHITELISTED_HOST, PATH, DATA)
                .doOnSuccess(res -> {
                    System.out.println("POST request wrongly succeeded.");
                    Assert.fail();
                })
                .doOnError(ex -> {
                    // Ensure correct exception is thrown
                    System.out.println("Failed to POST request: " + ex.getMessage());
                    Assert.assertThat(ex, Matchers.instanceOf(ForbiddenException.class));
                    Assert.assertThat(ex.getMessage(), Matchers.containsString("Failed to validate host"));
                })
                .test() // no need to assert client is closed; request is rejected before client is created
                .await(5000, TimeUnit.MILLISECONDS);
    }
}