package com.tracelink.dnp.sdk.context.logging.js;

import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.graal.GraalEventContext;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.Arrays;
import java.util.List;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.fail;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({MPFConfigRetrieverRegistry.class, ProducerRegistry.class, KafkaProducer.class})
public class ContextLoggerJsTest extends JsTestBase {

    private static final String scriptLocation = "src/test/resources/js/context/logging/contextLogTest.js";

    @Test
    public void testTrace() {
        PowerMockito.when(contextLogger.isTraceEnabled()).thenReturn(true);

        GraalEventContext graalEventContext = createContext("testTrace");
        assertThat(graalEventContext, is(not(nullValue())));

        graalEventContext.handleEvent("")
                .doOnSuccess(str -> Json.decodeValue(str, TypeReferences.MAP_STRING_OBJECT)
                        .onSuccess(map -> {
                            assertThat(map.containsKey("enabled"), is(true));
                            assertThat(map.get("enabled"), is(true));
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .assertNoErrors();

        Mockito.verify(contextLogger).isTraceEnabled();

        ArgumentCaptor<String> msgCaptor;
        ArgumentCaptor<String> argCaptor1;
        ArgumentCaptor<String> argCaptor2;
        ArgumentCaptor<Object[]> varCaptor;
        ArgumentCaptor<Throwable> exCaptor;
        {
            msgCaptor = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger).trace(msgCaptor.capture());
            assertThat(msgCaptor.getAllValues().get(0), is("Hello trace"));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            argCaptor1 = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger).trace(msgCaptor.capture(), argCaptor1.capture());
            assertThat(msgCaptor.getValue(), is("Hello trace format"));
            assertThat(argCaptor1.getValue(), is("trace"));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            argCaptor1 = ArgumentCaptor.forClass(String.class);
            argCaptor2 = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger).trace(msgCaptor.capture(), argCaptor1.capture(), argCaptor2.capture());
            assertThat(msgCaptor.getValue(), is("Hello trace double format"));
            assertThat(argCaptor1.getValue(), is("trace1"));
            assertThat(argCaptor2.getValue(), is("trace2"));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            varCaptor = ArgumentCaptor.forClass(Object[].class);
            List<String> expected = Arrays.asList("trace1", "trace2", "trace3");
            Mockito.verify(contextLogger).trace(msgCaptor.capture(), varCaptor.capture());
            assertThat(msgCaptor.getValue(), is("Hello trace variable format"));
            assertThat(varCaptor.getAllValues().size(), is(3));
            assertThat(varCaptor.getAllValues(), is(expected));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            exCaptor = ArgumentCaptor.forClass(Throwable.class);
            Mockito.verify(contextLogger).trace(msgCaptor.capture(), exCaptor.capture());
            assertThat(msgCaptor.getValue(), is("Hello trace exception"));
            assertThat(exCaptor.getValue().getMessage(), is("Bad things for trace"));
        }
    }

    @Test
    public void testDebug() {
        PowerMockito.when(contextLogger.isDebugEnabled()).thenReturn(true);

        GraalEventContext graalEventContext = createContext("testDebug");
        assertThat(graalEventContext, is(not(nullValue())));

        graalEventContext.handleEvent("")
                .doOnSuccess(str -> Json.decodeValue(str, TypeReferences.MAP_STRING_OBJECT)
                        .onSuccess(map -> {
                            assertThat(map.containsKey("enabled"), is(true));
                            assertThat(map.get("enabled"), is(true));
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .assertNoErrors();

        Mockito.verify(contextLogger).isDebugEnabled();

        ArgumentCaptor<String> msgCaptor;
        ArgumentCaptor<String> argCaptor1;
        ArgumentCaptor<String> argCaptor2;
        ArgumentCaptor<Object[]> varCaptor;
        ArgumentCaptor<Throwable> exCaptor;
        {
            msgCaptor = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger, Mockito.times(2)).debug(msgCaptor.capture());
            assertThat(msgCaptor.getAllValues().get(0), is("Hello debug"));
            assertThat(msgCaptor.getAllValues().get(1), is("Console debug"));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            argCaptor1 = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger).debug(msgCaptor.capture(), argCaptor1.capture());
            assertThat(msgCaptor.getValue(), is("Hello debug format"));
            assertThat(argCaptor1.getValue(), is("debug"));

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
            Mockito.verify(contextLogger).debug(msgCaptor.capture(), varCaptor.capture());
            assertThat(msgCaptor.getValue(), is("Hello debug variable format"));
            assertThat(varCaptor.getAllValues().size(), is(3));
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
        PowerMockito.when(contextLogger.isInfoEnabled()).thenReturn(true);

        GraalEventContext graalEventContext = createContext("testInfo");
        assertThat(graalEventContext, is(not(nullValue())));

        graalEventContext.handleEvent("")
                .doOnSuccess(str -> Json.decodeValue(str, TypeReferences.MAP_STRING_OBJECT)
                        .onSuccess(map -> {
                            assertThat(map.containsKey("enabled"), is(true));
                            assertThat(map.get("enabled"), is(true));
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .assertNoErrors();

        Mockito.verify(contextLogger).isInfoEnabled();

        ArgumentCaptor<String> msgCaptor;
        ArgumentCaptor<String> argCaptor1;
        ArgumentCaptor<String> argCaptor2;
        ArgumentCaptor<Object[]> varCaptor;
        ArgumentCaptor<Throwable> exCaptor;
        {
            msgCaptor = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger, Mockito.times(3)).info(msgCaptor.capture());
            assertThat(msgCaptor.getAllValues().get(0), is("Hello info"));
            assertThat(msgCaptor.getAllValues().get(1), is("Console info"));
            assertThat(msgCaptor.getAllValues().get(2), is("Console log"));

            msgCaptor = ArgumentCaptor.forClass(String.class);
            argCaptor1 = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger).info(msgCaptor.capture(), argCaptor1.capture());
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
        PowerMockito.when(contextLogger.isWarnEnabled()).thenReturn(true);

        GraalEventContext graalEventContext = createContext("testWarn");
        assertThat(graalEventContext, is(not(nullValue())));

        graalEventContext.handleEvent("")
                .doOnSuccess(str -> Json.decodeValue(str, TypeReferences.MAP_STRING_OBJECT)
                        .onSuccess(map -> {
                            assertThat(map.containsKey("enabled"), is(true));
                            assertThat(map.get("enabled"), is(true));
                        })
                        .onFailure(ex -> fail("Failed parsing response: " + ex.getMessage())))
                .test()
                .assertNoErrors();

        Mockito.verify(contextLogger).isWarnEnabled();

        ArgumentCaptor<String> msgCaptor;
        ArgumentCaptor<String> argCaptor1;
        ArgumentCaptor<String> argCaptor2;
        ArgumentCaptor<Object[]> varCaptor;
        ArgumentCaptor<Throwable> exCaptor;
        {
            msgCaptor = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger, Mockito.times(2)).warn(msgCaptor.capture());
            assertThat(msgCaptor.getAllValues().get(0), is("Hello warn"));
            assertThat(msgCaptor.getAllValues().get(1), is("Console warn"));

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
            assertThat(exCaptor.getValue().getMessage(), is("Bad things for warn"));
        }
    }

    @Test
    public void testError() {
        PowerMockito.when(contextLogger.isErrorEnabled()).thenReturn(true);

        GraalEventContext graalEventContext = createContext("testError");
        assertThat(graalEventContext, is(not(nullValue())));

        graalEventContext.handleEvent("")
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

    private GraalEventContext createContext(String handlerEntryPoint) {
        return createEventContext(dnpContextJs, scriptLocation, handlerEntryPoint);
    }
}
