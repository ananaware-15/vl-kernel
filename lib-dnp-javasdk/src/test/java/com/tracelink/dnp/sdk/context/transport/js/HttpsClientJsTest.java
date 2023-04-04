package com.tracelink.dnp.sdk.context.transport.js;

import com.tracelink.dnp.api.context.transport.rx.HttpsClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.transport.HttpsTestHelper;
import com.tracelink.dnp.sdk.context.transport.rx.HttpsClientRxImpl;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.http.HttpClient;
import io.vertx.reactivex.core.http.HttpClientRequest;
import org.apache.commons.lang3.tuple.Triple;
import org.hamcrest.Matchers;
import org.junit.Assert;
import org.junit.Before;
import org.junit.Test;

import java.util.Map;

import static org.powermock.api.mockito.PowerMockito.whenNew;

public class HttpsClientJsTest extends JsTestBase {

    private static final String SCRIPT_LOCATION = "src/test/resources/js/context/transport/httpsClientTest.js";

    /**
     * Construct a HttpsClientJsTest.
     */
    public HttpsClientJsTest() {
        super(SCRIPT_LOCATION);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        HttpsTestHelper httpsTestHelper = new HttpsTestHelper();
        Triple<HttpsClientRx, HttpClient, HttpClientRequest> clientTriple =
                httpsTestHelper.mockHttpsClientForPost(true, vertx);
        httpsClientRx = clientTriple.getLeft();
        whenNew(HttpsClientRxImpl.class).withAnyArguments().thenReturn((HttpsClientRxImpl) httpsClientRx);
    }

    @Test
    public void testPostSuccess() throws InterruptedException {
        String host = "hooks.slack.com";
        String path = "/services/abc/xyz";
        String testName = "testPostSuccess";

        JsTestEntity jsTestEntity = createEntity("testPost");
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> {
                    io.vertx.core.json.JsonObject data = new io.vertx.core.json.JsonObject().put("name", "test");
                    return jsTestEntity.asyncExecute(createEvent(testName, host, path, data));
                })
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    Assert.assertThat(res.size(), Matchers.is(9));
                    Assert.assertThat(res.getInteger("statusCode"), Matchers.is(200));
                    Assert.assertThat(res.getString("reasonPhrase"), Matchers.is("OK"));
                    Assert.assertThat(res.getInteger("contentLength"), Matchers.is(1000));
                    Assert.assertThat(res.getString("contentType"), Matchers.is("1000"));
                    Assert.assertThat(res.getString("rawContent"), Matchers.is("{\"message\":\"OK\"}"));
                    Assert.assertThat(res.getString("headerValue"), Matchers.is("bar"));
                    Assert.assertThat(res.getString("message"), Matchers.is("OK"));

                    JsonObject headers = res.getJsonObject("headers");
                    Assert.assertThat(headers.size(), Matchers.is(1));
                    Assert.assertThat(headers.getString("foo"), Matchers.is("bar"));

                    JsonObject jsonContent = res.getJsonObject("jsonContent");
                    Assert.assertThat(jsonContent.size(), Matchers.is(1));
                    Assert.assertThat(jsonContent.getString("message"), Matchers.is("OK"));

                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .await()
                .assertNoErrors();
    }

    @Test
    public void testPostSuccess_CustomHeaders() throws Exception {
        String host = "hooks.slack.com";
        String path = "/services/abc/xyz";
        String testName = "testPostSuccess";

        JsTestEntity jsTestEntity = createEntity("testPostCustomHeaders");
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> {
                    io.vertx.core.json.JsonObject data = new io.vertx.core.json.JsonObject().put("name", "test");
                    io.vertx.core.json.JsonObject customHeaders =
                            new io.vertx.core.json.JsonObject().put("server", "apache");
                    return jsTestEntity.asyncExecute(createEvent(testName, host, path, data, customHeaders));
                })
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    Assert.assertThat(res.size(), Matchers.is(9));
                    Assert.assertThat(res.getInteger("statusCode"), Matchers.is(200));
                    Assert.assertThat(res.getString("reasonPhrase"), Matchers.is("OK"));
                    Assert.assertThat(res.getInteger("contentLength"), Matchers.is(1000));
                    Assert.assertThat(res.getString("contentType"), Matchers.is("1000"));
                    Assert.assertThat(res.getString("rawContent"), Matchers.is("{\"message\":\"OK\"}"));
                    Assert.assertThat(res.getString("headerValue"), Matchers.is("bar"));
                    Assert.assertThat(res.getString("message"), Matchers.is("OK"));

                    JsonObject headers = res.getJsonObject("headers");
                    Assert.assertThat(headers.size(), Matchers.is(1));
                    Assert.assertThat(headers.getString("foo"), Matchers.is("bar"));

                    JsonObject jsonContent = res.getJsonObject("jsonContent");
                    Assert.assertThat(jsonContent.size(), Matchers.is(1));
                    Assert.assertThat(jsonContent.getString("message"), Matchers.is("OK"));

                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .await()
                .assertNoErrors();
    }

    @Test
    public void testPostFailure_HostNotWhitelisted() throws Exception {
        String host = "google.com";
        String path = "/services/abc/xyz";
        String testName = "testPostSuccess";

        JsTestEntity jsTestEntity = createEntity("testPost");
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> {
                    io.vertx.core.json.JsonObject data = new io.vertx.core.json.JsonObject().put("name", "test");
                    return jsTestEntity.asyncExecute(createEvent(testName, host, path, data));
                })
                .doOnError(ex -> {
                    Assert.assertThat(ex, Matchers.instanceOf(ForbiddenException.class));
                    Assert.assertThat(ex.getMessage(), Matchers.is("Failed to validate host " + host));
                })
                .test()
                .await()
                .assertError(ForbiddenException.class);
    }

    private String createEvent(String testName, String host, String path, io.vertx.core.json.JsonObject data) {
        return createEvent(testName, host, path, data, new io.vertx.core.json.JsonObject());
    }

    private String createEvent(String testName,
                               String host,
                               String path,
                               io.vertx.core.json.JsonObject data,
                               io.vertx.core.json.JsonObject headers) {
        Map<String, Object> event = Map.of(
                "testName", testName,
                "host", host,
                "path", path,
                "data", data,
                "headers", headers
        );
        return Json.encode(event).orElse("");
    }
}