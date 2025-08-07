package com.tracelink.dnp.sdk.context.transport.js;

import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Single;
import org.junit.Before;
import org.junit.Test;

public class MemoClientJsTest extends JsTestBase {

    private static final String SCRIPT_LOCATION = "src/test/resources/js/context/transport/memoClientTest.js";
    private static final String TOPIC = "foo.bar.v1";
    private JsTestEntity jsEntity;

    public MemoClientJsTest() {
        super(SCRIPT_LOCATION);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        jsEntity = createEntity();
    }

    @Test
    public void testDispatch() {
        asyncExecute("dispatch")
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    private Single<String> asyncExecute(String testName) {
        JsonObject testData = new JsonObject()
                .put("test", testName)
                .put("topic", TOPIC);
        return jsEntity.asyncExecute(testData.toString());
    }
}
