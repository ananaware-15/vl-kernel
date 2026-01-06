package com.tracelink.dnp.sdk.context.transport.js;

import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.transport.HttpsTestHelper;
import com.tracelink.dnp.sdk.context.transport.rx.HttpsClientRxImpl;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.hamcrest.Matchers;
import org.junit.Before;
import org.junit.Test;

import java.util.Map;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.powermock.api.mockito.PowerMockito.whenNew;

public class HttpsClientJsTest extends JsTestBase {

    private static final String SCRIPT_LOCATION = "src/test/resources/js/context/transport/httpsClientTest.js";
    private static final String HOST = "hooks.slack.com";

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
        httpsTestHelper.mockMetrics();
        var mockClients = httpsTestHelper.mockHttpsClientForPost(true, vertx, HOST, dnpContext);
        httpsClientRx = mockClients.getHttpsClientRx();
        whenNew(HttpsClientRxImpl.class).withAnyArguments().thenReturn((HttpsClientRxImpl) httpsClientRx);
    }

    @Test
    public void testPostSuccess() throws InterruptedException {
        String path = "/services/abc/xyz";
        String testName = "testPostSuccess";
        JsTestEntity jsTestEntity = createEntity("testPost");
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> {
                    io.vertx.core.json.JsonObject data = new io.vertx.core.json.JsonObject().put("name", "test");
                    return jsTestEntity.asyncExecute(createEvent(testName, HOST, path, data));
                })
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.size(), Matchers.is(9));
                    assertThat(res.getInteger("statusCode"), Matchers.is(200));
                    assertThat(res.getString("reasonPhrase"), Matchers.is("OK"));
                    assertThat(res.getInteger("contentLength"), Matchers.is(1000));
                    assertThat(res.getString("contentType"), Matchers.is("1000"));
                    assertThat(res.getString("rawContent"), Matchers.is("{\"message\":\"OK\"}"));
                    assertThat(res.getString("headerValue"), Matchers.is("bar"));
                    assertThat(res.getString("message"), Matchers.is("OK"));
                    JsonObject headers = res.getJsonObject("headers");
                    assertThat(headers.size(), Matchers.is(1));
                    assertThat(headers.getString("foo"), Matchers.is("bar"));
                    JsonObject jsonContent = res.getJsonObject("jsonContent");
                    assertThat(jsonContent.size(), Matchers.is(1));
                    assertThat(jsonContent.getString("message"), Matchers.is("OK"));
                    return res;
                })
                .doOnError(Throwable::printStackTrace)
                .test()
                .await()
                .assertNoErrors();
    }
    @Test
    public void testPostSuccess_CustomHeaders() throws Exception {
        String path = "/services/abc/xyz";
        String testName = "testPostSuccess";
        JsTestEntity jsTestEntity = createEntity("testPostCustomHeaders");
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> {
                    io.vertx.core.json.JsonObject data = new io.vertx.core.json.JsonObject().put("name", "test");
                    io.vertx.core.json.JsonObject customHeaders =
                            new io.vertx.core.json.JsonObject().put("server", "apache");
                    return jsTestEntity.asyncExecute(createEvent(testName, HOST, path, data, customHeaders));
                })
                .flatMap(json -> JsonObject.fromJson(json).toSingle())
                .map(res -> {
                    assertThat(res.size(), Matchers.is(9));
                    assertThat(res.getInteger("statusCode"), Matchers.is(200));
                    assertThat(res.getString("reasonPhrase"), Matchers.is("OK"));
                    assertThat(res.getInteger("contentLength"), Matchers.is(1000));
                    assertThat(res.getString("contentType"), Matchers.is("1000"));
                    assertThat(res.getString("rawContent"), Matchers.is("{\"message\":\"OK\"}"));
                    assertThat(res.getString("headerValue"), Matchers.is("bar"));
                    assertThat(res.getString("message"), Matchers.is("OK"));
                    JsonObject headers = res.getJsonObject("headers");
                    assertThat(headers.size(), Matchers.is(1));
                    assertThat(headers.getString("foo"), Matchers.is("bar"));
                    JsonObject jsonContent = res.getJsonObject("jsonContent");
                    assertThat(jsonContent.size(), Matchers.is(1));
                    assertThat(jsonContent.getString("message"), Matchers.is("OK"));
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
                    assertThat(ex, Matchers.instanceOf(ForbiddenException.class));
                    assertThat(ex.getMessage(), Matchers.is("Failed to validate host " + host));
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