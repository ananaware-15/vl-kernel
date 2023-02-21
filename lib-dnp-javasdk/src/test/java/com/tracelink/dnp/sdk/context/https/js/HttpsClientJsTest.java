package com.tracelink.dnp.sdk.context.https.js;

import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.junit.Before;
import org.junit.Test;

import java.util.HashMap;
import java.util.Map;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertThat;

public class HttpsClientJsTest extends JsTestBase {

    private JsTestEntity jsEntity;

    private static final String SCRIPT_LOCATION = "src/test/resources/js/context/https/httpsClientTest.js";

    /**
     * Construct a HttpsClientJsTest.
     */
    public HttpsClientJsTest() {
        super(SCRIPT_LOCATION);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
        jsEntity = createEntity();
    }

    @Test
    public void testPostSuccess() throws InterruptedException {
        String host = "hooks.slack.com";
        String path = "/services/abc/xyz";
        String testName = "testPostSuccess";
        Single.just(testName)
                .observeOn(Schedulers.io())
                .flatMap(ign -> jsEntity.asyncExecute(createEvent(testName, host, path, "", new HashMap<>())))
//                .flatMap(json -> JsonObject.fromJson(json).toSingle())
//                .map(res -> {
//                    assertThat(res.containsKey("timerId"), is(true));
//                    assertThat(res.getLong("timerId"), is(not(0L)));
//                    return res.getLong("timerId");
//                })
//                .doOnSuccess(timerId::set)
                .doOnError(Throwable::printStackTrace)
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    private String createEvent(String testName, String host, String path, String data) {
        return createEvent(testName, host, path, data, new HashMap<>());
    }

    private String createEvent(String testName, String host, String path, String data, Map<String, Object> headers) {
        Map<String, Object> event = Map.of(
                "testName", testName,
                "host", host,
                "path", path,
                "headers", headers
        );
        return Json.encode(event).orElse("");
    }
}