package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.dnp.utils.parser.TypeReferences;
import org.junit.Test;

import java.util.Map;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

public class JsPoolOptionsTest {

    private static final String options = "{"
            + "\"minIdle\":5000,"
            + "\"maxIdle\":9000,"
            + "\"maxTotal\":4000,"
            + "\"timeBetweenEvictionRunsMillis\":10,"
            + "\"softMinEvictableIdleTimeMillis\":20,"
            + "\"numTestsPerEvictionRun\":3142}";

    private static final String maxTotal = "{"
            + "\"maxTotal\":500,"
            + "\"numTestsPerEvictionRun\":3142}";

    @Test
    public void testDefaults() {
        JsPoolOptions jsPoolOptions = new JsPoolOptions();

        assertThat(jsPoolOptions.getMinIdle(), is(0));
        assertThat(jsPoolOptions.getMaxIdle(), is(0));
        assertThat(jsPoolOptions.getMaxTotal(), is(200));
        assertThat(jsPoolOptions.getNumTestsPerEvictionRun(), is(2));
        assertThat(jsPoolOptions.getSoftMinEvictableIdleTimeMillis(), is(-1L));
        assertThat(jsPoolOptions.getTimeBetweenEvictionRunsMillis(), is(-1L));
    }

    @Test
    public void testDeserialize() throws Throwable {
        JsPoolOptions jsPoolOptions = Json.decodeValue(options, JsPoolOptions.class)
                .orElseThrow(ex -> ex);

        assertThat(jsPoolOptions.getMinIdle(), is(5000));
        assertThat(jsPoolOptions.getMaxIdle(), is(9000));
        assertThat(jsPoolOptions.getMaxTotal(), is(4000));
        assertThat(jsPoolOptions.getNumTestsPerEvictionRun(), is(3142));
        assertThat(jsPoolOptions.getSoftMinEvictableIdleTimeMillis(), is(20L));
        assertThat(jsPoolOptions.getTimeBetweenEvictionRunsMillis(), is(10L));
    }

    @Test
    public void testFromMap() throws Throwable {
        Map<String, Object> optionsMap = Json.decodeValue(options, TypeReferences.MAP_STRING_OBJECT)
                .orElseThrow(ex -> ex);

        JsPoolOptions jsPoolOptions = JsPoolOptions.fromMap(optionsMap);
        assertThat(jsPoolOptions.getMinIdle(), is(5000));
        assertThat(jsPoolOptions.getMaxIdle(), is(9000));
        assertThat(jsPoolOptions.getMaxTotal(), is(4000));
        assertThat(jsPoolOptions.getNumTestsPerEvictionRun(), is(3142));
        assertThat(jsPoolOptions.getSoftMinEvictableIdleTimeMillis(), is(20L));
        assertThat(jsPoolOptions.getTimeBetweenEvictionRunsMillis(), is(10L));
    }

    @Test
    public void testMaxTotalFromMap() throws Throwable {
        Map<String, Object> optionsMap = Json.decodeValue(maxTotal, TypeReferences.MAP_STRING_OBJECT)
                .orElseThrow(ex -> ex);

        JsPoolOptions jsPoolOptions = JsPoolOptions.fromMap(optionsMap);
        assertThat(jsPoolOptions.getMinIdle(), is(0));
        assertThat(jsPoolOptions.getMaxIdle(), is(0));
        assertThat(jsPoolOptions.getMaxTotal(), is(500));
        assertThat(jsPoolOptions.getNumTestsPerEvictionRun(), is(3142));
        assertThat(jsPoolOptions.getSoftMinEvictableIdleTimeMillis(), is(-1L));
        assertThat(jsPoolOptions.getTimeBetweenEvictionRunsMillis(), is(-1L));
    }

    @Test
    public void testConfigOptions() throws Throwable {
        Map<String, Object> optionsMap = Json.decodeValue(maxTotal, TypeReferences.MAP_STRING_OBJECT)
                .orElseThrow(ex -> ex);

        JsPoolOptions jsPoolOptions = new JsConfigOptions(Map.of("jsPoolOptions", optionsMap)).getPoolOptions();
        assertThat(jsPoolOptions.getMinIdle(), is(0));
        assertThat(jsPoolOptions.getMaxIdle(), is(0));
        assertThat(jsPoolOptions.getMaxTotal(), is(500));
        assertThat(jsPoolOptions.getNumTestsPerEvictionRun(), is(3142));
        assertThat(jsPoolOptions.getSoftMinEvictableIdleTimeMillis(), is(-1L));
        assertThat(jsPoolOptions.getTimeBetweenEvictionRunsMillis(), is(-1L));
    }

    @Test
    public void testConfigOptionsJsonObject() throws Throwable {
        JsonObject jsonObject = new JsonObject();
        jsonObject.put("maxTotal", 600);
        jsonObject.put("numTestsPerEvictionRun", 50);

        JsPoolOptions jsPoolOptions = new JsConfigOptions(Map.of("jsPoolOptions", jsonObject)).getPoolOptions();
        assertThat(jsPoolOptions.getMinIdle(), is(0));
        assertThat(jsPoolOptions.getMaxIdle(), is(0));
        assertThat(jsPoolOptions.getMaxTotal(), is(600));
        assertThat(jsPoolOptions.getNumTestsPerEvictionRun(), is(50));
        assertThat(jsPoolOptions.getSoftMinEvictableIdleTimeMillis(), is(-1L));
        assertThat(jsPoolOptions.getTimeBetweenEvictionRunsMillis(), is(-1L));
    }

}