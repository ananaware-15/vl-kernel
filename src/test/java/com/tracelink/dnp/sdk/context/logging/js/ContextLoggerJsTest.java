package com.tracelink.dnp.sdk.context.logging.js;

import com.tracelink.dnp.api.configuration.LoggingConfiguration;
import com.tracelink.dnp.api.context.worldview.rx.TLDBClientRx;
import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.JsTestEntity;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;
import org.hamcrest.CoreMatchers;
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
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.fail;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class ContextLoggerJsTest extends JsTestBase {

    private static final String scriptLocation = "src/test/resources/js/context/logging/contextLogTest.js";

    public ContextLoggerJsTest() {
        super(scriptLocation);
    }

    @Test
    public void testTrace() {
        final String funcName = "testTrace";
        PowerMockito.when(contextLogger.isTraceEnabled()).thenReturn(true);

        JsTestEntity jsEntity = createEntity(funcName);
        jsEntity.asyncExecute()
                .doOnSuccess(str -> Json.decodeValue(str, TypeReferences.MAP_STRING_OBJECT)
                        .onSuccess(map -> {
                            assertThat(map.containsKey("enabled"), is(true));
                            assertThat(map.get("enabled"), is(true));
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .assertNoErrors();

        Mockito.verify(contextLogger, Mockito.times(2)).isTraceEnabled();

        ArgumentCaptor<String> msgCaptor;
        ArgumentCaptor<String> argCaptor1;
        ArgumentCaptor<String> argCaptor2;
        ArgumentCaptor<Object[]> varCaptor;
        ArgumentCaptor<Throwable> exCaptor;
        {
            msgCaptor = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger, Mockito.times(2)).trace(msgCaptor.capture());
            assertThat(msgCaptor.getAllValues().get(0), is("Hello trace"));
            assertThat(msgCaptor.getAllValues().get(1), is("Hello trace supplier"));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            argCaptor1 = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger, Mockito.times(2)).trace(msgCaptor.capture(), argCaptor1.capture());
            assertThat(msgCaptor.getValue(), is("Hello trace format"));
            assertThat(argCaptor1.getValue(), is("trace"));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            argCaptor1 = ArgumentCaptor.forClass(String.class);
            argCaptor2 = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger, Mockito.times(3)).trace(msgCaptor.capture(), argCaptor1.capture(), argCaptor2.capture());
            assertThat(msgCaptor.getAllValues().get(1), is("Hello trace double format"));
            assertThat(argCaptor1.getAllValues().get(1), is("trace1"));
            assertThat(argCaptor2.getAllValues().get(1), is("trace2"));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            varCaptor = ArgumentCaptor.forClass(Object[].class);
            List<String> expected = Arrays.asList("trace1", "trace2", "trace3");
            Mockito.verify(contextLogger, Mockito.times(1)).trace(msgCaptor.capture(), varCaptor.capture());
            assertThat(msgCaptor.getAllValues().get(0), is("Hello trace variable format"));
            assertThat(varCaptor.getAllValues().size(), is(expected.size()));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            exCaptor = ArgumentCaptor.forClass(Throwable.class);
            Mockito.verify(contextLogger).trace(msgCaptor.capture(), exCaptor.capture());
            assertThat(msgCaptor.getValue(), is("Hello trace exception"));
            assertThat(exCaptor.getValue().getMessage(), is("Bad things for trace"));
        }
    }

    @Test
    public void testDebug() {
        final String funcName = "testDebug";
        PowerMockito.when(contextLogger.isDebugEnabled()).thenReturn(true);

        JsTestEntity jsEntity = createEntity(funcName);
        jsEntity.asyncExecute()
                .doOnSuccess(str -> Json.decodeValue(str, TypeReferences.MAP_STRING_OBJECT)
                        .onSuccess(map -> {
                            assertThat(map.containsKey("enabled"), is(true));
                            assertThat(map.get("enabled"), is(true));
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .assertNoErrors();

        Mockito.verify(contextLogger, Mockito.times(2)).isDebugEnabled();

        ArgumentCaptor<String> msgCaptor;
        ArgumentCaptor<String> argCaptor1;
        ArgumentCaptor<String> argCaptor2;
        ArgumentCaptor<Object[]> varCaptor;
        ArgumentCaptor<Throwable> exCaptor;
        {
            msgCaptor = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger, Mockito.atLeast(3)).debug(msgCaptor.capture());
            int captorValuesSize = msgCaptor.getAllValues().size();
            assertThat(msgCaptor.getAllValues().get(captorValuesSize - 3), is("Hello debug"));
            assertThat(msgCaptor.getAllValues().get(captorValuesSize - 2), is("Hello debug supplier"));
            assertThat(msgCaptor.getAllValues().get(captorValuesSize - 1), is("Console debug"));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            argCaptor1 = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger,Mockito.times(2)).debug(msgCaptor.capture(), argCaptor1.capture());
            assertThat(msgCaptor.getValue(), is("Hello debug format"));
            assertThat(argCaptor1.getValue(), is("debug"));

            // This captor is 3 times, JsExecutor then test file then JsExecutor again
            msgCaptor = ArgumentCaptor.forClass(String.class);
            argCaptor1 = ArgumentCaptor.forClass(String.class);
            argCaptor2 = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger).debug(msgCaptor.capture(), argCaptor1.capture(), argCaptor2.capture());
            assertThat(msgCaptor.getValue(), is("Hello debug double format"));
            assertThat(argCaptor1.getValue(), is("debug1"));
            assertThat(argCaptor2.getValue(), is("debug2"));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            varCaptor = ArgumentCaptor.forClass(Object[].class);
            List<String> expected = Arrays.asList("debug1", "debug2", "debug3");
            Mockito.verify(contextLogger, Mockito.times(1)).debug(msgCaptor.capture(), varCaptor.capture());
            assertThat(msgCaptor.getAllValues().get(0), is("Hello debug variable format"));
            assertThat(varCaptor.getAllValues().size(), is(expected.size()));
            assertThat(varCaptor.getAllValues(), is(expected));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            exCaptor = ArgumentCaptor.forClass(Throwable.class);
            Mockito.verify(contextLogger).debug(msgCaptor.capture(), exCaptor.capture());
            assertThat(msgCaptor.getValue(), is("Hello debug exception"));
            assertThat(exCaptor.getValue().getMessage(), is("Bad things for debug"));
        }
    }

    @Test
    public void testInfo() {
        final String funcName = "testInfo";
        PowerMockito.when(contextLogger.isInfoEnabled()).thenReturn(true);

        JsTestEntity jsEntity = createEntity(funcName);
        jsEntity.asyncExecute()
                .doOnSuccess(str -> Json.decodeValue(str, TypeReferences.MAP_STRING_OBJECT)
                        .onSuccess(map -> {
                            assertThat(map.containsKey("enabled"), is(true));
                            assertThat(map.get("enabled"), is(true));
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .assertNoErrors();

        Mockito.verify(contextLogger, Mockito.times(2)).isInfoEnabled();

        ArgumentCaptor<String> msgCaptor;
        ArgumentCaptor<String> argCaptor1;
        ArgumentCaptor<String> argCaptor2;
        ArgumentCaptor<Object[]> varCaptor;
        ArgumentCaptor<Throwable> exCaptor;
        {
            msgCaptor = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger, Mockito.times(4)).info(msgCaptor.capture());
            assertThat(msgCaptor.getAllValues().get(0), is("Hello info"));
            assertThat(msgCaptor.getAllValues().get(1), is("Hello info supplier"));
            assertThat(msgCaptor.getAllValues().get(2), is("Console info"));
            assertThat(msgCaptor.getAllValues().get(3), is("Console log"));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            argCaptor1 = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger, Mockito.atLeast(1)).info(msgCaptor.capture(), argCaptor1.capture());
            assertThat(msgCaptor.getValue(), is("Hello info format"));
            assertThat(argCaptor1.getValue(), is("info"));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            argCaptor1 = ArgumentCaptor.forClass(String.class);
            argCaptor2 = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger).info(msgCaptor.capture(), argCaptor1.capture(), argCaptor2.capture());
            assertThat(msgCaptor.getValue(), is("Hello info double format"));
            assertThat(argCaptor1.getValue(), is("info1"));
            assertThat(argCaptor2.getValue(), is("info2"));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            varCaptor = ArgumentCaptor.forClass(Object[].class);
            List<String> expected = Arrays.asList("info1", "info2", "info3");
            Mockito.verify(contextLogger).info(msgCaptor.capture(), varCaptor.capture());
            assertThat(msgCaptor.getValue(), is("Hello info variable format"));
            assertThat(varCaptor.getAllValues().size(), is(3));
            assertThat(varCaptor.getAllValues(), is(expected));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            exCaptor = ArgumentCaptor.forClass(Throwable.class);
            Mockito.verify(contextLogger).info(msgCaptor.capture(), exCaptor.capture());
            assertThat(msgCaptor.getValue(), is("Hello info exception"));
            assertThat(exCaptor.getValue().getMessage(), is("Bad things for info"));
        }
    }

    @Test
    public void testWarn() {
        final String funcName = "testWarn";
        PowerMockito.when(contextLogger.isWarnEnabled()).thenReturn(true);

        JsTestEntity jsEntity = createEntity(funcName);
        jsEntity.asyncExecute()
                .doOnSuccess(str -> Json.decodeValue(str, TypeReferences.MAP_STRING_OBJECT)
                        .onSuccess(map -> {
                            assertThat(map.containsKey("enabled"), is(true));
                            assertThat(map.get("enabled"), is(true));
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .assertNoErrors();

        Mockito.verify(contextLogger, Mockito.times(2)).isWarnEnabled();

        ArgumentCaptor<String> msgCaptor;
        ArgumentCaptor<String> argCaptor1;
        ArgumentCaptor<String> argCaptor2;
        ArgumentCaptor<Object[]> varCaptor;
        ArgumentCaptor<Throwable> exCaptor;
        {
            msgCaptor = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger, Mockito.times(3)).warn(msgCaptor.capture());
            assertThat(msgCaptor.getAllValues().get(0), is("Hello warn"));
            assertThat(msgCaptor.getAllValues().get(1), is("Hello warn supplier"));
            assertThat(msgCaptor.getAllValues().get(2), is("Console warn"));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            argCaptor1 = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger).warn(msgCaptor.capture(), argCaptor1.capture());
            assertThat(msgCaptor.getValue(), is("Hello warn format"));
            assertThat(argCaptor1.getValue(), is("warn"));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            argCaptor1 = ArgumentCaptor.forClass(String.class);
            argCaptor2 = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger).warn(msgCaptor.capture(), argCaptor1.capture(), argCaptor2.capture());
            assertThat(msgCaptor.getValue(), is("Hello warn double format"));
            assertThat(argCaptor1.getValue(), is("warn1"));
            assertThat(argCaptor2.getValue(), is("warn2"));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            varCaptor = ArgumentCaptor.forClass(Object[].class);
            List<String> expected = Arrays.asList("warn1", "warn2", "warn3");
            Mockito.verify(contextLogger).warn(msgCaptor.capture(), varCaptor.capture());
            assertThat(msgCaptor.getValue(), is("Hello warn variable format"));
            assertThat(varCaptor.getAllValues().size(), is(3));
            assertThat(varCaptor.getAllValues(), is(expected));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            exCaptor = ArgumentCaptor.forClass(Throwable.class);
            Mockito.verify(contextLogger).warn(msgCaptor.capture(), exCaptor.capture());
            assertThat(msgCaptor.getValue(), is("Hello warn exception"));

            Throwable ex = exCaptor.getValue();
            assertThat(ex.getMessage(), is("Bad things for warn"));

            var stack = ex.getStackTrace();
            assertThat(stack.length, is(3));
            for (StackTraceElement stackTraceElement : stack) {
                assertThat(stackTraceElement.getClassName(), is("contextLogTest"));
                assertThat(stackTraceElement.getFileName(), endsWith(scriptLocation));
            }
        }
    }

    @Test
    public void testError() {
        final String funcName = "testError";
        PowerMockito.when(contextLogger.isErrorEnabled()).thenReturn(true);

        JsTestEntity jsEntity = createEntity(funcName);
        jsEntity.asyncExecute()
                .doOnSuccess(str -> Json.decodeValue(str, TypeReferences.MAP_STRING_OBJECT)
                        .onSuccess(map -> {
                            assertThat(map.containsKey("enabled"), is(true));
                            assertThat(map.get("enabled"), is(true));
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .assertNoErrors();

        Mockito.verify(contextLogger).isErrorEnabled();

        ArgumentCaptor<String> msgCaptor;
        ArgumentCaptor<String> argCaptor1;
        ArgumentCaptor<String> argCaptor2;
        ArgumentCaptor<Object[]> varCaptor;
        ArgumentCaptor<Throwable> exCaptor;
        {
            msgCaptor = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger, Mockito.times(2)).error(msgCaptor.capture());
            assertThat(msgCaptor.getAllValues().get(0), is("Hello error"));
            assertThat(msgCaptor.getAllValues().get(1), is("Console error"));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            argCaptor1 = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger).error(msgCaptor.capture(), argCaptor1.capture());
            assertThat(msgCaptor.getValue(), is("Hello error format"));
            assertThat(argCaptor1.getValue(), is("error"));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            argCaptor1 = ArgumentCaptor.forClass(String.class);
            argCaptor2 = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger).error(msgCaptor.capture(), argCaptor1.capture(), argCaptor2.capture());
            assertThat(msgCaptor.getValue(), is("Hello error double format"));
            assertThat(argCaptor1.getValue(), is("error1"));
            assertThat(argCaptor2.getValue(), is("error2"));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            varCaptor = ArgumentCaptor.forClass(Object[].class);
            List<String> expected = Arrays.asList("error1", "error2", "error3");
            Mockito.verify(contextLogger).error(msgCaptor.capture(), varCaptor.capture());
            assertThat(msgCaptor.getValue(), is("Hello error variable format"));
            assertThat(varCaptor.getAllValues().size(), is(3));
            assertThat(varCaptor.getAllValues(), is(expected));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            exCaptor = ArgumentCaptor.forClass(Throwable.class);
            Mockito.verify(contextLogger, Mockito.times(2)).error(msgCaptor.capture(), exCaptor.capture());
            assertThat(msgCaptor.getAllValues().get(0), is("Hello error exception"));
            assertThat(msgCaptor.getAllValues().get(1), is("Error: Console error exception"));
            assertThat(exCaptor.getAllValues().get(0).getMessage(), is("Bad things for error"));
            assertThat(exCaptor.getAllValues().get(1).getMessage(), is("Console error exception"));
        }
    }

    @Test
    public void testAddBusinessContext() {
        final String funcName = "testBusinessContext";
        JsTestEntity jsEntity = createEntity(funcName);
        jsEntity.asyncExecute()
                .doOnSuccess(str -> Json.decodeValue(str, TypeReferences.MAP_STRING_OBJECT)
                        .onSuccess(map -> {
                            Map initialBusinessContext = (LinkedHashMap) map.get("initialBusinessContext");
                            assertThat(initialBusinessContext, notNullValue());
                            assertEquals(0, initialBusinessContext.size());

                            Map addOneToBusinessContext = (LinkedHashMap) map.get("addOneToBusinessContext");
                            assertThat(addOneToBusinessContext, notNullValue());
                            assertEquals(1, addOneToBusinessContext.size());

                            Map addMultiToBusinessContext = (LinkedHashMap) map.get("addMultiToBusinessContext");
                            assertThat(addMultiToBusinessContext, notNullValue());
                            assertEquals(5, addMultiToBusinessContext.size());

                            Map removeOneBusinessContext = (LinkedHashMap) map.get("removeOneBusinessContext");
                            assertThat(removeOneBusinessContext, notNullValue());
                            assertEquals(4, removeOneBusinessContext.size());

                            Map removeMultiToBusinessContext = (LinkedHashMap) map.get("removeMultiToBusinessContext");
                            assertThat(removeMultiToBusinessContext, notNullValue());
                            assertEquals(2, removeMultiToBusinessContext.size());

                            Map clearedBusinessContext = (LinkedHashMap) map.get("clearedBusinessContext");
                            assertThat(clearedBusinessContext, notNullValue());
                            assertEquals(0, clearedBusinessContext.size());
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .assertNoErrors();
        ArgumentCaptor<String> msgCaptor;
        ArgumentCaptor<String> argCaptor1;
        ArgumentCaptor<String> argCaptor2;
        ArgumentCaptor<Object[]> varCaptor;
        ArgumentCaptor<Throwable> exCaptor;

        {
            msgCaptor = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger, Mockito.atLeast(15)).getBusinessContext();
            Mockito.verify(contextLogger, Mockito.times(2)).info(msgCaptor.capture());
            assertThat(msgCaptor.getAllValues().get(0), is("ohh Wow, business context in show!!!"));
            assertThat(msgCaptor.getAllValues().get(1), is("ohh Nooo, business context gone!!!"));
        }
    }

}
