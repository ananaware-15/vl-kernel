package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import org.apache.commons.compress.utils.Lists;
import org.junit.Test;

import java.util.Map;

import static org.hamcrest.Matchers.containsInAnyOrder;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

public class JsContextOptionsTest {

    private static final String options = "{"
            + "\"debuggingSource\":\"my-handler.js\","
            + "\"inspect\":9229,"
            + "\"inspect.Path\":\"local\","
            + "\"inspect.Suspend\":true,"
            + "\"debugHandlers\":[\"my-handler-1.js\",\"my-handler-2.js\"]}";

    @Test
    public void testDefaults() {
        JsContextOptions jsContextOptions = new JsContextOptions();
        assertThat(jsContextOptions.getDebuggingSource(), is(""));
        assertThat(jsContextOptions.getInspect(), is("localhost:9229"));
        assertThat(jsContextOptions.getInspectPath(), is(not(emptyOrNullString())));
        assertThat(jsContextOptions.isInspectSuspend(), is(false));
        assertThat(jsContextOptions.getDebugHandlers(), is(Lists.newArrayList()));
    }

    @Test
    public void testDeserialize() throws Throwable {
        JsContextOptions jsContextOptions = Json.decodeValue(options, JsContextOptions.class)
                .orElseThrow(ex -> ex);

        assertThat(jsContextOptions.getDebuggingSource(), is("my-handler.js"));
        assertThat(jsContextOptions.getInspect(), is(9229));
        assertThat(jsContextOptions.getInspectPath(), is("local"));
        assertThat(jsContextOptions.isInspectSuspend(), is(true));
        assertThat(jsContextOptions.getDebugHandlers(), containsInAnyOrder("my-handler-1.js", "my-handler-2.js"));
    }

    @Test
    public void testFromMap() throws Throwable {
        Map<String, Object> optionsMap = Json.decodeValue(options, TypeReferences.MAP_STRING_OBJECT)
                .orElseThrow(ex -> ex);

        JsContextOptions jsContextOptions = JsContextOptions.fromMap(optionsMap);
        assertThat(jsContextOptions.getDebuggingSource(), is("my-handler.js"));
        assertThat(jsContextOptions.getInspect(), is(9229));
        assertThat(jsContextOptions.getInspectPath(), is("local"));
        assertThat(jsContextOptions.isInspectSuspend(), is(true));
        assertThat(jsContextOptions.getDebugHandlers(), containsInAnyOrder("my-handler-1.js", "my-handler-2.js"));
    }
}
