package com.tracelink.dnp.sdk.context.configuration;

import com.tracelink.dnp.api.annotation.TLConfiguration;
import com.tracelink.dnp.api.configuration.BaseConfiguration;
import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.vertx.core.json.Json;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class ConfigurationClientImplTest {

    private MyConfig myConfig;
    private ConfigurationClient configClient;

    @Before
    public void beforeEach() {
        myConfig = new MyConfig();

        JsonObject jsonObject = JsonObject.fromJson(Json.encode(myConfig)).orElse(new JsonObject());
        configClient = new ConfigurationClientImpl(jsonObject);
    }

    @Test
    public void getValueTest() {
        assertThat(configClient.getValue("strValue", String.class), is(myConfig.strValue));
        assertThat(configClient.getValue("intValue", Integer.class), is(myConfig.intValue));
    }

    @Test
    public void getListValuesTest() {
        assertThat(configClient.getListValues("listValue", Collections.emptyList(), String.class),
                is(myConfig.listValue));
    }

    @Test
    public void mapToTest() {
        MyConfig config = configClient.mapTo(MyConfig.class);
        assertThat(config, is(notNullValue()));
        assertThat(config.strValue, is(myConfig.strValue));
        assertThat(config.intValue, is(myConfig.intValue));
        assertThat(config.listValue, is(myConfig.listValue));
        assertThat(config.getLogging().getLoggingLevel().size(), is(1));
        assertThat(config.getLogging().getLoggingLevel().get(0).getPackageName(), is("root"));
        assertThat(config.getLogging().getLoggingLevel().get(0).getLogLevel(), is("DEBUG"));
    }

    @Test
    public void mapToExTest() {
        // JSON string includes more fields than there are in MyClass
        String json = "{\"logging\":{\"businessContext\":{},\"loggingLevel\":[{\"packageName\":\"root\"," +
                "\"logLevel\":\"DEBUG\"}]},\"strValue\":\"Hello\",\"intValue\":42,\"listValue\":[\"val1\",\"val2\"]," +
                "\"policyLoaderIntervalMs\":\"60000\",\"enableAuthz\":\"true\",\"enableOPA\":\"true\"}";

        ConfigurationClient client = new ConfigurationClientImpl(JsonObject.fromJson(json).orElse(new JsonObject()));

        MyConfig config = client.mapTo(MyConfig.class);
        assertThat(config, is(notNullValue()));
        assertThat(config.strValue, is(myConfig.strValue));
        assertThat(config.intValue, is(myConfig.intValue));
        assertThat(config.listValue, is(myConfig.listValue));
        assertThat(config.getLogging().getLoggingLevel().size(), is(1));
        assertThat(config.getLogging().getLoggingLevel().get(0).getPackageName(), is("root"));
        assertThat(config.getLogging().getLoggingLevel().get(0).getLogLevel(), is("DEBUG"));
    }

    @Test
    public void mapToFailureNullTest() {
        var mapTry = configClient.tryMapTo(null);
        assertThat(mapTry.isFailure(), is(true));

        Throwable cause = mapTry.getCause();
        assertThat(cause, is(instanceOf(IllegalArgumentException.class)));
        assertThat(cause.getMessage(), is("configClass required"));
    }

    @Test
    public void mapToFailureAnnotationTest() {
        var mapTry = configClient.tryMapTo(MyOtherConfig.class);
        assertThat(mapTry.isFailure(), is(true));

        Throwable cause = mapTry.getCause();
        assertThat(cause, is(instanceOf(IllegalArgumentException.class)));
        assertThat(cause.getMessage(), is("configClass must be annotated with @TLConfiguration"));
    }

    @SuppressWarnings("unused")
    @TLConfiguration
    private static class MyConfig extends BaseConfiguration {
        private String strValue = "Hello";
        private int intValue = 42;
        private List<String> listValue = Arrays.asList("val1", "val2");

        public MyConfig() {
            getLogging().getLoggingLevel().setLoggingLevels("root:DEBUG");
        }

        public String getStrValue() {
            return strValue;
        }

        public void setStrValue(String strValue) {
            this.strValue = strValue;
        }

        public int getIntValue() {
            return intValue;
        }

        public void setIntValue(int intValue) {
            this.intValue = intValue;
        }

        public List<String> getListValue() {
            return listValue;
        }

        public void setListValue(List<String> listValue) {
            this.listValue = listValue;
        }
    }

    @SuppressWarnings("unused")
    private static class MyOtherConfig {
        private String strValue = "Hello";
        private int intValue = 42;
        private List<String> listValue = Arrays.asList("val1", "val2");

        public String getStrValue() {
            return strValue;
        }

        public void setStrValue(String strValue) {
            this.strValue = strValue;
        }

        public int getIntValue() {
            return intValue;
        }

        public void setIntValue(int intValue) {
            this.intValue = intValue;
        }

        public List<String> getListValue() {
            return listValue;
        }

        public void setListValue(List<String> listValue) {
            this.listValue = listValue;
        }
    }
}
