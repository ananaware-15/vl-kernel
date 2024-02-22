package com.tracelink.dnp.sdk.context.configuration.js;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.configuration.ConfigurationClientImpl;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.polyglot.Language;
import com.tracelink.dnp.sdk.polyglot.PolyglotInterop;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
import com.tracelink.dnp.sdk.utils.ContextPoolHelper;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import org.apache.commons.lang3.StringUtils;
import org.junit.After;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Arrays;
import java.util.List;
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
    private ReferencedObject<GraalContext> contextRef;

    public ConfigurationClientJsTest() {
        super(scriptLocation);
    }

    @BeforeClass
    public static void beforeAll() {
        MicrometerMetricsOptions options = new MicrometerMetricsOptions();
        BackendRegistries.setupBackend(options);

        ContextLogger logger = UnitTestUtils.createUnitTestLogger(ConfigurationClientJsTest.class);
        ContextPoolHelper.initGraalContextPool(logger);
    }

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        mySubConfig = new MyConfig(
                "mySubStrValue",
                23,
                true,
                "SuperFunTime",
                Arrays.asList(1010, 2020));

        myConfig = new MyConfig(
                "myStrValue",
                42,
                false,
                mySubConfig,
                Arrays.asList("value1", "value2", "value3"));

        contextRef = ContextPoolHelper.borrowContext();
    }

    @After
    public void afterEach() {
        contextRef.forceRelease(true);
        super.afterEach();
    }

    @Test
    public void getStringTest() {
        String key = "strValue";
        String input = createEvent("string", key);

        JsTestEntity jsEntity = createEntity(setupSpy());
        jsEntity.asyncExecute(input)
                .doOnSuccess(result -> {
                    Map<String, Object> data = JsonObject.fromJson(result).map(JsonObject::getMap).orElse(Maps.newHashMap());
                    assertThat(data.containsKey("key"), is(true));
                    assertThat(data.containsKey("subKey"), is(true));
                    assertThat(data.containsKey("missing"), is(true));

                    assertThat(data.get("key"), is(myConfig.strValue));
                    assertThat(data.get("subKey"), is(mySubConfig.strValue));
                    assertThat(data.get("missing"), is("defaultString"));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void getNumberTest() {
        String key = "numValue";
        String input = createEvent("number", key);

        JsTestEntity jsEntity = createEntity(setupSpy());
        jsEntity.asyncExecute(input)
                .doOnSuccess(result -> {
                    Map<String, Object> data = JsonObject.fromJson(result).map(JsonObject::getMap).orElse(Maps.newHashMap());
                    assertThat(data.containsKey("key"), is(true));
                    assertThat(data.containsKey("subKey"), is(true));
                    assertThat(data.containsKey("missing"), is(true));

                    assertThat(data.get("key"), is(myConfig.numValue));
                    assertThat(data.get("subKey"), is(mySubConfig.numValue));
                    assertThat(data.get("missing"), is(12345));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void getBooleanTest() {
        String key = "boolValue";
        String input = createEvent("boolean", key);

        JsTestEntity jsEntity = createEntity(setupSpy());
        jsEntity.asyncExecute(input)
                .doOnSuccess(result -> {
                    Map<String, Object> data = JsonObject.fromJson(result).map(JsonObject::getMap).orElse(Maps.newHashMap());
                    assertThat(data.containsKey("key"), is(true));
                    assertThat(data.containsKey("subKey"), is(true));
                    assertThat(data.containsKey("missing"), is(true));

                    assertThat(data.get("key"), is(myConfig.boolValue));
                    assertThat(data.get("subKey"), is(mySubConfig.boolValue));
                    assertThat(data.get("missing"), is(true));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void getObjectTest() {
        String key = "objValue";
        String input = createEvent("object", key);

        JsTestEntity jsEntity = createEntity(setupSpy());
        jsEntity.asyncExecute(input)
                .doOnSuccess(result -> {
                    Map<String, Object> data = JsonObject.fromJson(result).map(JsonObject::getMap).orElse(Maps.newHashMap());
                    assertThat(data.containsKey("key"), is(true));
                    assertThat(data.containsKey("subKey"), is(true));
                    assertThat(data.containsKey("missing"), is(true));

                    assertThat(data.get("key"), is(mySubConfig.toMap()));
                    assertThat(data.get("subKey"), is(mySubConfig.objValue));
                    assertThat(data.get("missing"), is(Map.of("name", "NotFound")));

                    ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
                    Mockito.verify(contextLogger, Mockito.times(2)).info(msgCaptor.capture());
                    assertThat(msgCaptor.getAllValues().get(0), is("data.key.strValue = " + mySubConfig.strValue));
                    assertThat(msgCaptor.getAllValues().get(1), is("data.missing.name = NotFound"));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    @Test
    public void getArrayTest() {
        String key = "listValue";
        String input = createEvent("array", key);

        JsTestEntity jsEntity = createEntity(setupSpy());
        jsEntity.asyncExecute(input)
                .doOnSuccess(result -> {
                    Map<String, Object> data = JsonObject.fromJson(result).map(JsonObject::getMap).orElse(Maps.newHashMap());
                    assertThat(data.containsKey("key"), is(true));
                    assertThat(data.containsKey("subKey"), is(true));
                    assertThat(data.containsKey("missing"), is(true));

                    assertThat(data.get("key"), is(myConfig.listValue));
                    assertThat(data.get("subKey"), is(mySubConfig.listValue));
                    assertThat(data.get("missing"), is(List.of("NotFound")));

                    String keyValue = StringUtils.join(myConfig.listValue.toArray(), ",");
                    String subKeyValue = StringUtils.join(mySubConfig.listValue.toArray(), ",");
                    ArgumentCaptor<String> msgCaptor = ArgumentCaptor.forClass(String.class);
                    Mockito.verify(contextLogger, Mockito.times(4)).info(msgCaptor.capture());
                    assertThat(msgCaptor.getAllValues().get(0), is("data.key = " + keyValue));
                    assertThat(msgCaptor.getAllValues().get(1), is("data.subKey = " + subKeyValue));
                    assertThat(msgCaptor.getAllValues().get(2), is("data.missing = NotFound"));
                    assertThat(msgCaptor.getAllValues().get(3), is("data.empty = "));
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();
    }

    private DnpContextJs setupSpy() {
        PolyglotInterop interop = PolyglotInterop.builder()
                .withLanguage(Language.JavaScriptLegacy)
                .withLogger(contextLogger)
                .withContext(contextRef.data())
                .build();

        JsonObject configuration = JsonObject.mapFrom(myConfig).getOrElseGet(ex -> null);
        ConfigurationClientJs configClient = new ConfigurationClientJs(new ConfigurationClientImpl(configuration), interop);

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

        return JsonObject.of(map).encode().orElse("");
    }

    @SuppressWarnings("unused")
    private static class MyConfig {
        private String strValue;
        private int numValue;
        private boolean boolValue;
        private Object objValue;
        private List<Object> listValue;

        public MyConfig() {
        }

        public MyConfig(String strValue, int numValue, boolean boolValue, Object objValue, List<Object> listValue) {
            this.strValue = strValue;
            this.numValue = numValue;
            this.boolValue = boolValue;
            this.objValue = objValue;
            this.listValue = listValue;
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

        public boolean isBoolValue() {
            return boolValue;
        }

        public void setBoolValue(boolean boolValue) {
            this.boolValue = boolValue;
        }

        public Object getObjValue() {
            return objValue;
        }

        public void setObjValue(Object objValue) {
            this.objValue = objValue;
        }

        public List<Object> getListValue() {
            return listValue;
        }

        public void setListValue(List<Object> listValue) {
            this.listValue = listValue;
        }

        Map<String, Object> toMap() {
            return Map.of(
                    "strValue", strValue,
                    "numValue", numValue,
                    "boolValue", boolValue,
                    "objValue", objValue,
                    "listValue", listValue
            );
        }
    }
}

