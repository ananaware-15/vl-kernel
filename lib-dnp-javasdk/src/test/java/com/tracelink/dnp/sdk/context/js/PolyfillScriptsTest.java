package com.tracelink.dnp.sdk.context.js;

import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.is;

public class PolyfillScriptsTest extends JsTestBase {
    private static final String SCRIPT_LOCATION = "src/test/resources/js/context/js/global-tests.js";

    public PolyfillScriptsTest() {
        super(SCRIPT_LOCATION);
    }

    @Test
    public void testGlobalProcess() {
        String key = "foo";
        String value = "bar";
        System.setProperty(key, value);

        var entity = createEntity("testGlobalProcess");
        entity.asyncExecute()
                .doOnSuccess(resp -> contextLogger.debug("Finished testGlobalProcess: " + resp))
                .flatMap(resp -> Json.decodeValue(resp, TypeReferences.MAP_STRING_OBJECT).toSingle())
                .map(resp -> {
                    // Check engine value
                    assertThat(resp.get("engine"), is("graaljs"));

                    // Verify we can read and write properties
                    assertThat(resp.get(key), is(value));
                    String newValue = System.getProperty(key);
                    assertThat(newValue, is(value + "!"));
                    return resp;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        // Sleep a bit to let the process.nextTick() be invoked
        TestUtils.sleep(200);

        // Verify the callback was executed with the correct parameters
        ArgumentCaptor<String> infoMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(contextLogger).info(infoMsg.capture());
        assertThat(infoMsg.getValue(), is("callback text=foobar index=1 success=true"));
    }
}
