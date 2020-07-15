package com.tracelink.dnp.sdk.context.logging.js;

import com.tracelink.dnp.sdk.context.JsTestBase;
import com.tracelink.dnp.sdk.context.js.DnpContextJsImpl;
import com.tracelink.dnp.utils.functional.Try;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Source;
import org.graalvm.polyglot.Value;
import org.junit.Before;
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

import static com.tracelink.dnp.utils.ResourceUtils.loadResource;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
public class ContextLoggerJsImplTest extends JsTestBase {

    private Context context;
    private DnpContextJsImpl dnpContextJs;

    @Before
    public void beforeEach() throws Exception {
        super.beforeEach();

        context = createContext();
        context.eval(Source.create(LANG, loadResource("/js/context/logging/contextLogTest.js")));

        dnpContextJs = new DnpContextJsImpl(dnpContext).init(context);
    }

    @Test
    public void testTrace() {
        PowerMockito.when(contextLogger.isTraceEnabled()).thenReturn(true);

        Value func = context.getBindings(LANG).getMember("testTrace");
        assertThat(func, is(not(nullValue())));

        var result = Try.of(() -> func.execute(dnpContextJs));
        assertThat(result.isSuccess(), is(true));
        assertThat(result.get().isBoolean(), is(true));
        assertThat(result.get().asBoolean(), is(true));

        Mockito.verify(contextLogger).isTraceEnabled();

        ArgumentCaptor<String> msgCaptor;
        ArgumentCaptor<String> argCaptor1;
        ArgumentCaptor<String> argCaptor2;
        ArgumentCaptor<Object[]> varCaptor;
        ArgumentCaptor<Throwable> exCaptor;
        {
            msgCaptor = ArgumentCaptor.forClass(String.class);
            Mockito.verify(contextLogger).trace(msgCaptor.capture());
            assertThat(msgCaptor.getValue(), is("Hello trace"));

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
}
