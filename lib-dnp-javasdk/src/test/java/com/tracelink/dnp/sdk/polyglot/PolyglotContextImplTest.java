package com.tracelink.dnp.sdk.polyglot;

import com.tracelink.dnp.utils.functional.Try;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Value;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;

import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.endsWith;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.anyBoolean;

public class PolyglotContextImplTest extends PolyglotTestBase {

    private PolyglotTestOutput testOutput;
    private PolyglotContext polyglotContext;

    public PolyglotContextImplTest() {
        super(BASE_ROOT_DIRECTORY.resolve("polyglot/simple"));
    }

    @Before
    public void beforeEach() {
        super.beforeEach();

        testOutput = new PolyglotTestOutput();
        Context context = PolyglotTestUtils.createContext(fileSystem, testOutput);
        polyglotContext = Mockito.spy(new PolyglotContextImpl(context, Language.JavaScript, metricRegistry, logger));
    }

    @After
    public void afterEach() {
        super.afterEach();
        polyglotContext.close(true);
    }

    @Test
    public void testEnterLeave() {
        polyglotContext.enter();
        polyglotContext.leave();

        Mockito.verify(polyglotContext, Mockito.times(0)).close(anyBoolean());
    }

    @Test
    public void testEnterLeaveClose() {
        polyglotContext.enter();
        polyglotContext.close(true);
        polyglotContext.leave();

        ArgumentCaptor<Boolean> captor = ArgumentCaptor.forClass(Boolean.class);
        Mockito.verify(polyglotContext, Mockito.times(2)).close(captor.capture());
        assertTrue(captor.getAllValues().get(0));
        assertTrue(captor.getAllValues().get(1));
    }

    @Test
    public void testParse() {
        PolyglotSource source = createSource(rootDirectory.resolve("main.js"));
        Value parse = polyglotContext.parse(source);
        assertThat(parse, is(notNullValue()));
        assertThat(parse.isNull(), is(false));
    }

    @Test
    public void testEval() {
        PolyglotSource source = createSource(rootDirectory.resolve("main.js"));
        Value eval = polyglotContext.eval(source);
        assertThat(eval, is(notNullValue()));
        assertThat(eval.isNull(), is(false));
        assertThat(eval.hasMember("main"), is(true));

        // Clear the current output buffer
        testOutput.reset();

        String id = uuid();
        Value result = eval.getMember("main").execute(id);
        Map<String, Object> resultMap = result.as(TypeLiterals.MAP_STRING_OBJECT);
        assertThat(resultMap.get("input"), is(id));

        String consoleOut = testOutput.toString();
        assertThat(consoleOut, is("Hello from JavaScript: " + id + "\n"));
    }

    @Test
    public void testExecute() {
        PolyglotSource source = createSource(rootDirectory.resolve("main.js"));
        String id = uuid();

        Try<Value> resultTry = polyglotContext.execute(source, "main", id);
        assertTrue(resultTry.isSuccess());
        Map<String, Object> resultMap = resultTry.get().as(TypeLiterals.MAP_STRING_OBJECT);
        assertThat(resultMap.get("input"), is(id));

        String consoleOut = testOutput.toString();
        assertThat(consoleOut, endsWith("Hello from JavaScript: " + id + "\n"));
    }
}
