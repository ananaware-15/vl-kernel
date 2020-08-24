package com.tracelink.dnp.sdk.context.configuration.js;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.configuration.ConfigurationClientImpl;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import org.apache.commons.collections4.MapUtils;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Map;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class ConfigurationClientJsTest extends JsTestBase {

    private static final String scriptLocation = "src/test/resources/js/context/configuration/configClientTest.js";

    private MyConfig myConfig;
    private MyConfig mySubConfig;

    public ConfigurationClientJsTest() {
        super(scriptLocation);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        mySubConfig = new MyConfig("mySubStrValue", 23, "SuperFunTime");
        myConfig = new MyConfig("myStrValue", 42, mySubConfig);
    }

    @Test
    public void getStringTest() {
        String key = "strValue";
        String input = createEvent("string", key);

        JsTestEntity jsEntity = createEntity(setupSpy());
        Try<String> result = jsEntity.execute(input);
        assertThat(result.isSuccess(), is(true));

        Map<String, Object> data = JsonObject.fromJson(result.get()).map(JsonObject::getMap).orElse(Maps.newHashMap());
        assertThat(data.containsKey("key"), is(true));
        assertThat(data.containsKey("subKey"), is(true));
        assertThat(data.containsKey("missing"), is(true));

        assertThat(data.get("key"), is(myConfig.strValue));
        assertThat(data.get("subKey"), is(mySubConfig.strValue));
        assertThat(data.get("missing"), is("defaultString"));
    }

    @Test
    public void getNumberTest() {
        String key = "numValue";
        String input = createEvent("number", key);

        JsTestEntity jsEntity = createEntity(setupSpy());
        Try<String> result = jsEntity.execute(input);
        assertThat(result.isSuccess(), is(true));

        Map<String, Object> data = JsonObject.fromJson(result.get()).map(JsonObject::getMap).orElse(Maps.newHashMap());
        assertThat(data.containsKey("key"), is(true));
        assertThat(data.containsKey("subKey"), is(true));
        assertThat(data.containsKey("missing"), is(true));

        assertThat(data.get("key"), is(myConfig.numValue));
        assertThat(data.get("subKey"), is(mySubConfig.numValue));
        assertThat(data.get("missing"), is(12345));
    }

    @Test
    public void getObjectTest() {
        String key = "objValue";
        String input = createEvent("object", key);

        JsTestEntity jsEntity = createEntity(setupSpy());
        Try<String> result = jsEntity.execute(input);
        assertThat(result.isSuccess(), is(true));

        Map<String, Object> data = JsonObject.fromJson(result.get()).map(JsonObject::getMap).orElse(Maps.newHashMap());
        assertThat(data.containsKey("key"), is(true));
        assertThat(data.containsKey("subKey"), is(true));
        assertThat(data.containsKey("missing"), is(true));

        assertThat(data.get("key"), is(mySubConfig.toMap()));
        assertThat(data.get("subKey"), is(mySubConfig.objValue));
        assertThat(data.get("missing"), is(Map.of("name", "NotFound")));
    }

    private DnpContextJs setupSpy() {
        JsonObject configuration = JsonObject.mapFrom(myConfig).getOrElseGet(ex -> null);
        ConfigurationClientJs configClient = new ConfigurationClientJs(new ConfigurationClientImpl(configuration));

        DnpContextJs spy = Mockito.spy(dnpContextJs);
        PowerMockito.when(spy.configuration()).thenReturn(configClient);
        return spy;
    }

    private String createEvent(String type, String key) {
        Map<String, Object> map = Map.of(
                "type", type,
                "key", key,
                "subKey", "objValue." + key
        );

        return new JsonObject(map).encode().orElse("");
    }

    @SuppressWarnings("unused")
    private static class MyConfig {
        private String strValue;
        private int numValue;
        private Object objValue;

        static MyConfig fromMap(Map<String, Object> map) {
            return new MyConfig(MapUtils.getString(map, "strValue"),
                    MapUtils.getIntValue(map, "numValue"),
                    map.get("objValue"));
        }

        public MyConfig() {
        }

        public MyConfig(String strValue, int numValue, Object objValue) {
            this.strValue = strValue;
            this.numValue = numValue;
            this.objValue = objValue;
        }

        public String getStrValue() {
            return strValue;
        }

        public void setStrValue(String strValue) {
            this.strValue = strValue;
        }

        public int getNumValue() {
            return numValue;
        }

        public void setNumValue(int numValue) {
            this.numValue = numValue;
        }

        public Object getObjValue() {
            return objValue;
        }

        public void setObjValue(Object objValue) {
            this.objValue = objValue;
        }

        Map<String, Object> toMap() {
            return Map.of(
                    "strValue", strValue,
                    "numValue", numValue,
                    "objValue", objValue
            );
        }
    }
}

