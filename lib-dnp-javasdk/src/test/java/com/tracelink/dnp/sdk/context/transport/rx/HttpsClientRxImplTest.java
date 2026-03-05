package com.tracelink.dnp.sdk.context.transport.rx;

import com.tracelink.dnp.api.context.transport.HttpResponseEntity;
import com.tracelink.dnp.api.context.transport.rx.HttpsClientRx;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.pojos.companyobjectmanager.queryhttpwhitelistresponsev1.CompanyObjectManagerQueryHttpWhitelistResponseV1;
import com.tracelink.dnp.pojos.companyobjectmanager.queryhttpwhitelistresponsev1.Data;
import com.tracelink.dnp.pojos.companyobjectmanager.queryhttpwhitelistresponsev1.Document;
import com.tracelink.dnp.pojos.companyobjectmanager.queryhttpwhitelistresponsev1.Payload;
import com.tracelink.dnp.sdk.context.ContextTestHelper;
import com.tracelink.dnp.sdk.context.transport.HttpsTestHelper;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.VertxException;
import io.vertx.core.http.HttpMethod;
import io.vertx.core.http.RequestOptions;
import io.vertx.reactivex.core.http.HttpClient;
import io.vertx.reactivex.core.http.HttpClientRequest;
import org.hamcrest.Matchers;
import org.junit.Assert;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import static com.tracelink.dnp.sdk.context.transport.rx.HttpsClientRxImpl.WHITELIST_EXPIRY;
import static com.tracelink.dnp.sdk.context.transport.rx.HttpsClientRxImpl.WHITELIST_KEY;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;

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
        HttpsTestHelper httpsTestHelper = new HttpsTestHelper(vertx);
        var mockClients = httpsTestHelper.mockHttpsClientForPost(true, HOST);

        HttpsClientRx httpsClientRx = mockClients.getHttpsClientRx();
        httpsClientRx.post(HOST, PATH, DATA)
                .doOnSuccess(res -> {
                    // Ensure the response is correct
                    assertThat(res.getStatusCode(), is(RESPONSE_CODE));
                    assertThat(res.getReasonPhrase(), is(REASON_PHRASE));
                    HttpResponseEntity entity = res.getEntity();
                    assertThat(entity.getContentLength(), is(Integer.valueOf(RESP_HEADER_VALUE)));
                    assertThat(entity.getContentType(), is(RESP_HEADER_VALUE));
                    assertThat(entity.getRawContent(), is(RAW_JSON_RESPONSE_BODY));
                    assertThat(entity.getJsonContent(),
                            is(JsonObject.fromJson(RAW_JSON_RESPONSE_BODY).orElse(new JsonObject())));

                    // Ensure Vert.x HTTP APIs are called with correct arguments
                    ArgumentCaptor<RequestOptions> requestOptionsCaptor = ArgumentCaptor.forClass(RequestOptions.class);
                    ArgumentCaptor<String> reqBodyCaptor = ArgumentCaptor.forClass(String.class);

                    HttpClient mockedHttpClient = mockClients.getHttpClient();
                    HttpClientRequest mockedHttpClientRequest = mockClients.getHttpClientRequest();

                    Mockito.verify(mockedHttpClient).rxRequest(requestOptionsCaptor.capture());
                    RequestOptions requestOptions = requestOptionsCaptor.getValue();

                    assertThat(requestOptions.getMethod(), is(HttpMethod.POST));
                    assertThat(requestOptions.getHost(), is(HOST));
                    assertThat(requestOptions.getURI(), is(PATH));
                    assertThat(requestOptions.isSsl(), is(true));
                    assertThat(requestOptions.getPort(), is(HttpsClientRxImpl.HTTPS_STANDARD_PORT));

                    Mockito.verify(mockedHttpClientRequest).rxSend(reqBodyCaptor.capture());
                    assertThat(reqBodyCaptor.getValue(), is(DATA.toString()));
                })
                .doOnError(ex -> {
                    System.out.println("Failed to POST request: " + ex.getMessage());
                    ex.printStackTrace();
                    Assert.fail();
                })
                .test()
                .assertValue(resp -> { // ensure client is closed at the end
                    Mockito.verify(mockClients.getHttpClient()).close();
                    return true;
                })
                .assertNoErrors()
                .await(5000, TimeUnit.MILLISECONDS);
    }

    @Test
    public void testPostSuccess_CustomWhitelist() throws InterruptedException {
        HttpsTestHelper httpsTestHelper = new HttpsTestHelper(vertx);
        var mockClients = httpsTestHelper.mockHttpsClientForPost(true, HOST);

        Mockito.when(mockClients.getMemcachedClientRx().get(anyString())).thenReturn(Maybe.empty());

        var whitelist = List.of(HOST, NON_WHITELISTED_HOST);
        Data data = new Data().withHttpWhitelist(whitelist);
        Payload payload = new Payload().withId(uuid()).withData(data);
        Document document = new Document().withPayload(payload);
        CompanyObjectManagerQueryHttpWhitelistResponseV1 response = new CompanyObjectManagerQueryHttpWhitelistResponseV1()
                .withDocuments(List.of(document));
        Mockito.when(mockClients.getContextRx().transport().events().send(anyString(), anyString(), any(), any(Class.class)))
                .thenReturn(Single.just(response));

        HttpsClientRx httpsClientRx = mockClients.getHttpsClientRx();
        httpsClientRx.post(NON_WHITELISTED_HOST, PATH, DATA)
                .doOnSuccess(res -> {
                    // Ensure the response is correct
                    assertThat(res.getStatusCode(), is(RESPONSE_CODE));
                    assertThat(res.getReasonPhrase(), is(REASON_PHRASE));
                    HttpResponseEntity entity = res.getEntity();
                    assertThat(entity.getContentLength(), is(Integer.valueOf(RESP_HEADER_VALUE)));
                    assertThat(entity.getContentType(), is(RESP_HEADER_VALUE));
                    assertThat(entity.getRawContent(), is(RAW_JSON_RESPONSE_BODY));
                    assertThat(entity.getJsonContent(),
                            is(JsonObject.fromJson(RAW_JSON_RESPONSE_BODY).orElse(new JsonObject())));

                    // Ensure Vert.x HTTP APIs are called with correct arguments
                    ArgumentCaptor<RequestOptions> requestOptionsCaptor = ArgumentCaptor.forClass(RequestOptions.class);
                    ArgumentCaptor<String> reqBodyCaptor = ArgumentCaptor.forClass(String.class);

                    HttpClient mockedHttpClient = mockClients.getHttpClient();
                    HttpClientRequest mockedHttpClientRequest = mockClients.getHttpClientRequest();

                    Mockito.verify(mockedHttpClient).rxRequest(requestOptionsCaptor.capture());
                    RequestOptions requestOptions = requestOptionsCaptor.getValue();

                    assertThat(requestOptions.getMethod(), is(HttpMethod.POST));
                    assertThat(requestOptions.getHost(), is(NON_WHITELISTED_HOST));
                    assertThat(requestOptions.getURI(), is(PATH));
                    assertThat(requestOptions.isSsl(), is(true));
                    assertThat(requestOptions.getPort(), is(HttpsClientRxImpl.HTTPS_STANDARD_PORT));

                    Mockito.verify(mockedHttpClientRequest).rxSend(reqBodyCaptor.capture());
                    assertThat(reqBodyCaptor.getValue(), is(DATA.toString()));
                })
                .doOnError(ex -> {
                    System.out.println("Failed to POST request: " + ex.getMessage());
                    ex.printStackTrace();
                    Assert.fail();
                })
                .test()
                .assertValue(resp -> { // ensure client is closed at the end
                    Mockito.verify(mockClients.getHttpClient()).close();
                    return true;
                })
                .assertNoErrors()
                .await(5000, TimeUnit.MILLISECONDS);

        String expectedKey = WHITELIST_KEY + mockClients.getContextRx().headers().event().contextualOwner();
        ArgumentCaptor<String> valueCaptor = ArgumentCaptor.forClass(String.class);
        Mockito.verify(mockClients.getMemcachedClientRx()).set(eq(expectedKey), eq(WHITELIST_EXPIRY), valueCaptor.capture());
        assertThat(valueCaptor.getValue(), is(Json.encode(whitelist).get()));
    }

    @Test
    public void testPostSuccess_CustomHeaders() throws InterruptedException {
        HttpsTestHelper httpsTestHelper = new HttpsTestHelper(vertx);
        var mockClients = httpsTestHelper.mockHttpsClientForPost(true, HOST);

        Map<String, Object> customHeaders = new HashMap<>();
        customHeaders.put(REQ_CUSTOM_HEADER_KEY, REQ_CUSTOM_HEADER_VALUE);

        HttpsClientRx httpsClientRx = mockClients.getHttpsClientRx();
        httpsClientRx.post(HOST, PATH, DATA, customHeaders)
                .doOnSuccess(res -> {
                    // Ensure response is correct
                    assertThat(res.getStatusCode(), is(RESPONSE_CODE));
                    assertThat(res.getReasonPhrase(), is(REASON_PHRASE));
                    HttpResponseEntity entity = res.getEntity();
                    assertThat(entity.getContentLength(), is(Integer.valueOf(RESP_HEADER_VALUE)));
                    assertThat(entity.getContentType(), is(RESP_HEADER_VALUE));
                    assertThat(entity.getRawContent(), is(RAW_JSON_RESPONSE_BODY));
                    assertThat(entity.getJsonContent(),
                            is(JsonObject.fromJson(RAW_JSON_RESPONSE_BODY).orElse(new JsonObject())));

                    // Ensure Vert.x HTTP APIs are called with correct arguments
                    ArgumentCaptor<RequestOptions> requestOptionsCaptor = ArgumentCaptor.forClass(RequestOptions.class);
                    ArgumentCaptor<String> reqBodyCaptor = ArgumentCaptor.forClass(String.class);

                    HttpClient mockedHttpClient = mockClients.getHttpClient();
                    HttpClientRequest mockedHttpClientRequest = mockClients.getHttpClientRequest();

                    Mockito.verify(mockedHttpClient).rxRequest(requestOptionsCaptor.capture());
                    RequestOptions requestOptions = requestOptionsCaptor.getValue();

                    assertThat(requestOptions.getMethod(), is(HttpMethod.POST));
                    assertThat(requestOptions.getHost(), is(HOST));
                    assertThat(requestOptions.getURI(), is(PATH));
                    assertThat(requestOptions.isSsl(), is(true));
                    assertThat(requestOptions.getPort(), is(HttpsClientRxImpl.HTTPS_STANDARD_PORT));

                    io.vertx.core.MultiMap capturedCustomHeaders = requestOptions.getHeaders();
                    var header = capturedCustomHeaders.get(REQ_CUSTOM_HEADER_KEY);
                    assertThat(header, Matchers.notNullValue());
                    assertThat(header, is(REQ_CUSTOM_HEADER_VALUE));

                    Mockito.verify(mockedHttpClientRequest).rxSend(reqBodyCaptor.capture());
                    assertThat(reqBodyCaptor.getValue(), is(DATA.toString()));
                })
                .doOnError(ex -> {
                    System.out.println("Failed to POST request: " + ex.getMessage());
                    Assert.fail();
                })
                .test()
                .assertValue(resp -> { // ensure client is closed at the end
                    Mockito.verify(mockClients.getHttpClient()).close();
                    return true;
                })
                .assertNoErrors()
                .await(5000, TimeUnit.MILLISECONDS);
    }

    @Test
    public void testPostFailure_InvalidWhitelist() throws InterruptedException {
        HttpsTestHelper httpsTestHelper = new HttpsTestHelper(vertx);
        var mockClients = httpsTestHelper.mockHttpsClientForPost(true, HOST);

        Mockito.when(mockClients.getMemcachedClientRx().get(anyString())).thenReturn(Maybe.empty());

        Data data = new Data().withHttpWhitelist(List.of(HOST, NON_WHITELISTED_HOST));
        Payload payload = new Payload().withId(uuid()).withData(data);
        Document document = new Document().withPayload(payload);
        CompanyObjectManagerQueryHttpWhitelistResponseV1 response = new CompanyObjectManagerQueryHttpWhitelistResponseV1()
                .withDocuments(List.of(document, document));
        Mockito.when(mockClients.getContextRx().transport().events().send(anyString(), anyString(), any(), any(Class.class)))
                .thenReturn(Single.just(response));

        HttpsClientRx httpsClientRx = mockClients.getHttpsClientRx();
        httpsClientRx.post(NON_WHITELISTED_HOST, PATH, DATA)
                .doOnSuccess(res -> {
                    System.out.println("POST request wrongly succeeded.");
                    Assert.fail();
                })
                .doOnError(ex -> {
                    // Because there is invalid data in COM NON_WHITELISTED_HOST won't be in the whitelist
                    // and the call will fail
                    System.out.println("Failed to POST request: " + ex.getMessage());
                    assertThat(ex, Matchers.instanceOf(ForbiddenException.class));
                    assertThat(ex.getMessage(), Matchers.containsString("Failed to validate host"));
                })
                .test() // no need to assert client is closed; request is rejected before client is created
                .await(5000, TimeUnit.MILLISECONDS);

        // Should not have attempted to set the whitelist in memcached
        Mockito.verify(mockClients.getMemcachedClientRx(), Mockito.never()).set(anyString(), anyInt(), anyString());
    }

    @Test
    public void testPostFailure_MemcachedKeyNotFoundAndHostNotWhitelisted() throws InterruptedException {
        HttpsTestHelper httpsTestHelper = new HttpsTestHelper(vertx);
        var mockClients = httpsTestHelper.mockHttpsClientForPost(true, "");
        Mockito.when(mockClients.getMemcachedClientRx().get(anyString())).thenReturn(Maybe.empty());
        mockClients.getModuleContext().getKernelConfiguration().getHttpWhitelist().add(NON_WHITELISTED_HOST);

        HttpsClientRx httpsClientRx = mockClients.getHttpsClientRx();
        httpsClientRx.post(HOST, PATH, DATA)
                .doOnSuccess(res -> {
                    System.out.println("POST request wrongly succeeded.");
                    Assert.fail();
                })
                .doOnError(ex -> {
                    // Ensure correct exception is thrown
                    System.out.println("Failed to POST request: " + ex.getMessage());
                    assertThat(ex, Matchers.instanceOf(ForbiddenException.class));
                    assertThat(ex.getMessage(), Matchers.containsString("Failed to validate host"));
                })
                .test() // no need to assert client is closed; request is rejected before client is created
                .await(5000, TimeUnit.MILLISECONDS);

        // Verify kernel configuration was used 3 times:
        // - once above when adding NON_WHITELISTED_HOST
        // - twice in HttpsClientRxImpl.getWhitelistFromKernelConfig(), first to check for null and then to get the data
        Mockito.verify(mockClients.getModuleContext().getKernelConfiguration(), Mockito.times(3)).getHttpWhitelist();
    }

    @Test
    public void testPostFailure_MemcachedErrorAndHostNotWhitelisted() throws InterruptedException {
        HttpsTestHelper httpsTestHelper = new HttpsTestHelper(vertx);
        var mockClients = httpsTestHelper.mockHttpsClientForPost(true, "");
        Mockito.when(mockClients.getMemcachedClientRx().get(anyString())).thenReturn(Maybe.error(new InternalServerErrorException("Expected")));
        mockClients.getModuleContext().getKernelConfiguration().getHttpWhitelist().add(NON_WHITELISTED_HOST);

        HttpsClientRx httpsClientRx = mockClients.getHttpsClientRx();
        httpsClientRx.post(HOST, PATH, DATA)
                .doOnSuccess(res -> {
                    System.out.println("POST request wrongly succeeded.");
                    Assert.fail();
                })
                .doOnError(ex -> {
                    // Ensure the correct exception is thrown
                    System.out.println("Failed to POST request: " + ex.getMessage());
                    assertThat(ex, Matchers.instanceOf(ForbiddenException.class));
                    assertThat(ex.getMessage(), Matchers.containsString("Failed to validate host"));
                })
                .test() // no need to assert client is closed; request is rejected before client is created
                .await(5000, TimeUnit.MILLISECONDS);

        // Verify kernel configuration was used 3 times:
        // - once above when adding NON_WHITELISTED_HOST
        // - twice in HttpsClientRxImpl.getWhitelistFromKernelConfig(), first to check for null and then to get the data
        Mockito.verify(mockClients.getModuleContext().getKernelConfiguration(), Mockito.times(3)).getHttpWhitelist();
    }

    @Test
    public void testPostFailure_ServerError() throws InterruptedException {
        HttpsTestHelper httpsTestHelper = new HttpsTestHelper(vertx);
        var mockClients = httpsTestHelper.mockHttpsClientForPost(false, HOST);

        HttpsClientRx httpsClientRx = mockClients.getHttpsClientRx();
        httpsClientRx.post(HOST, PATH, DATA)
                .doOnSuccess(res -> {
                    System.out.println("POST request wrongly succeeded.");
                    Assert.fail();
                })
                .doOnError(ex -> {
                    // Ensure correct exception is thrown
                    System.out.println("Failed to POST request: " + ex.getMessage());
                    assertThat(ex, Matchers.instanceOf(VertxException.class));
                    assertThat(ex.getMessage(), is(VERTX_EXCEPTION_MESSAGE));
                })
                .test()
                .assertError(ex -> { // ensure client is closed at the end, even on error
                    Mockito.verify(mockClients.getHttpClient()).close();
                    return true;
                })
                .await(5000, TimeUnit.MILLISECONDS);
    }

    @Test
    public void testPostFailure_HostNotWhitelisted() throws InterruptedException {
        HttpsTestHelper httpsTestHelper = new HttpsTestHelper(vertx);
        var mockClients = httpsTestHelper.mockHttpsClientForPost(true, HOST);

        HttpsClientRx httpsClientRx = mockClients.getHttpsClientRx();
        httpsClientRx.post(NON_WHITELISTED_HOST, PATH, DATA)
                .doOnSuccess(res -> {
                    System.out.println("POST request wrongly succeeded.");
                    Assert.fail();
                })
                .doOnError(ex -> {
                    // Ensure correct exception is thrown
                    System.out.println("Failed to POST request: " + ex.getMessage());
                    assertThat(ex, Matchers.instanceOf(ForbiddenException.class));
                    assertThat(ex.getMessage(), Matchers.containsString("Failed to validate host"));
                })
                .test() // no need to assert client is closed; request is rejected before client is created
                .await(5000, TimeUnit.MILLISECONDS);
    }
}