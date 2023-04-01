package com.tracelink.dnp.sdk.performance;

import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.sdk.JsVertxTestBase;
import com.tracelink.dnp.sdk.context.js.JsLanguageProvider;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.polyglot.Language;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import static org.hamcrest.Matchers.greaterThan;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class GraalPerformanceTest extends JsVertxTestBase {
    private static final String APP_NAME = "qe";
    private static final String MODULE_NAME = "module-perf";

    public GraalPerformanceTest() {
        super(APP_NAME, MODULE_NAME);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();
    }

    @Test(timeout = 90000L)
    public void invokeJsOperationsTest() {
        runJsOperationsTest(Language.JavaScriptLegacy);
        runJsOperationsTest(Language.JavaScriptLegacy);
    }

    @Test(timeout = 90000L)
    public void invokeJsOperationsTestNewJs() {
        runJsOperationsTest(Language.JavaScript);
        runJsOperationsTest(Language.JavaScript);
    }

    private void runJsOperationsTest(Language language) {
        mockFeatureToggleClientCheck(JsLanguageProvider.USE_NEW_JAVASCRIPT, language == Language.JavaScript);

        String eventInputName = "qe:hello-request:v1";
        EventClient eventClient = setupForEventProcessingAndGetEventClient(eventInputName);

        JsonObject request = new JsonObject().put("message", "test-browse-operation");
        long startTime = System.currentTimeMillis();
        Try<GenericTLObject> responseTry = eventClient.send(eventInputName,
                Json.decodeValue(request.encode(), GenericTLObject.class),
                GenericTLObject.class);
        long diff = System.currentTimeMillis() - startTime;

        assertTrue(responseTry.isSuccess());
        assertThat(diff, is(greaterThan(0L)));
        contextLogger.info("invokeJsOperationsTest DONE {}, took {} ms", language, diff);
    }
}
