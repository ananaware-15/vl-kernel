package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.sdk.polyglot.EngineDebugOptions;
import com.tracelink.dnp.sdk.polyglot.PolyglotConfig;
import com.tracelink.dnp.sdk.pool.ObjectPoolOptions;
import com.tracelink.dnp.utils.parser.JsonObject;
import org.junit.Before;
import org.junit.Test;
import org.mockito.Mockito;

import java.util.Collections;
import java.util.Map;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;

public class JavaScriptConfigTest {

    private PolyglotConfig polyglotConfig;
    private ConfigurationClient configurationClient;

    @Before
    public void beforeEach() {
        polyglotConfig = new JavaScriptConfig();
        configurationClient = Mockito.mock(ConfigurationClient.class);
    }

    @Test
    public void testGetExecuteTimeout() {
        long timeout = 5000;
        Mockito.when(configurationClient.getValue(eq("jsExecuteTimeoutMs"), anyLong(), any())).thenReturn(timeout);

        long configTimeout = polyglotConfig.getExecuteTimeout(configurationClient);
        assertThat(configTimeout, is(timeout));
    }

    @Test
    public void testGetObjectPoolOptions() {
        JsonObject poolOptions = new JsonObject().put("minIdle", 1).put("maxIdle", 2).put("maxTotal", 300);
        JsonObject config = new JsonObject().put("jsPoolOptions", poolOptions);
        ObjectPoolOptions options = polyglotConfig.getObjectPoolOptions(config);
        assertThat(options.getMinIdle(), is(poolOptions.getInteger("minIdle")));
        assertThat(options.getMaxIdle(), is(poolOptions.getInteger("maxIdle")));
        assertThat(options.getMaxTotal(), is(poolOptions.getInteger("maxTotal")));
    }

    @Test
    public void testGetDebugOptionsByClient() {
        EngineDebugOptions debugOptions = new EngineDebugOptions().withDebugHandlers(Collections.singletonList("main"));
        Mockito.when(configurationClient.getValue(eq("jsContextOptions"), any(), any())).thenReturn(debugOptions);

        EngineDebugOptions options = polyglotConfig.getDebugOptions(configurationClient);
        assertThat(options, is(debugOptions));
    }

    @Test
    public void testGetDebugOptionsByMap() {
        EngineDebugOptions debugOptions = new EngineDebugOptions().withDebugHandlers(Collections.singletonList("main"));
        JsonObject jsonObject = JsonObject.mapFrom(debugOptions).get();
        Map<String, Object> config = Map.of("jsContextOptions", jsonObject.getMap());

        EngineDebugOptions options = polyglotConfig.getDebugOptions(config);
        assertThat(options.toString(), is(debugOptions.toString()));
    }
}
