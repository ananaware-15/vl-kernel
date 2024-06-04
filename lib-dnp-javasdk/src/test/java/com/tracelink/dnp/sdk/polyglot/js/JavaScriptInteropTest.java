package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.sdk.polyglot.Language;
import com.tracelink.dnp.sdk.polyglot.PolyglotContext;
import com.tracelink.dnp.sdk.polyglot.PolyglotEngine;
import com.tracelink.dnp.sdk.polyglot.PolyglotInterop;
import com.tracelink.dnp.sdk.polyglot.PolyglotTestBase;
import com.tracelink.dnp.sdk.polyglot.TypeLiterals;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.lang3.RandomStringUtils;
import org.apache.commons.lang3.RandomUtils;
import org.graalvm.polyglot.Value;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.util.Map;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.startsWith;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;

public class JavaScriptInteropTest extends PolyglotTestBase {

    private PolyglotEngine engine;
    private PolyglotContext context;
    private PolyglotInterop interop;

    public JavaScriptInteropTest() {
        super(BASE_ROOT_DIRECTORY);
    }

    @Before
    public void beforeEach() {
        super.beforeEach();

        engine = createEngine();
        context = engine.newContext(logger);

        interop = PolyglotInterop.builder()
                .withLanguage(Language.JavaScript)
                .withContext(context)
                .withLogger(logger)
                .build();
    }

    @After
    public void afterEach() {
        close(context);
        close(engine);
    }

    @Test
    public void testToAsyncArrayBuffer() {
        ByteBuffer result = ByteBuffer.wrap(RandomUtils.nextBytes(20));
        Value value = interop.toAsyncArrayBuffer(Single.just(result));
        checkValue(value);
    }

    @Test
    public void testToAsyncBoolean() {
        boolean result = RandomUtils.nextBoolean();
        Value value = interop.toAsyncBoolean(Single.just(result));
        checkValue(value);
    }

    @Test
    public void testToAsyncElasticsearchSearchResult() {
        TestResult result = new TestResult();
        Value value = interop.toAsyncElasticsearchSearchResult(Single.just(result));
        checkValue(value);
    }

    @Test
    public void testToAsyncObject() {
        TestResult result = new TestResult();
        Value value = interop.toAsyncObject(Single.just(result));
        checkValue(value);
    }

    @Test
    public void testToAsyncObjectFromJson() {
        String result = new TestResult().toString();
        Value value = interop.toAsyncObjectFromJson(Single.just(result));
        checkValue(value);
    }

    @Test
    public void testToAsyncString() {
        String result = uuid();
        Value value = interop.toAsyncString(Single.just(result));
        checkValue(value);
    }

    @Test
    public void testToAsyncEmpty() {
        Value value = interop.toAsyncEmpty(Completable.complete());
        checkValue(value);
    }

    @Test
    public void testToGuestObject() {
        TestResult result = new TestResult();
        Value value = interop.toGuestObject(result);
        assertThat(value, is((notNullValue())));
        assertFalse(value.isNull());
        assertFalse(value.isProxyObject());

        Map<String, Object> valueMap = value.as(TypeLiterals.MAP_STRING_OBJECT);
        assertThat(valueMap.get("id"), is((long) result.id));
        assertThat(valueMap.get("name"), is(result.name));
    }

    @Test
    public void testToGuestObjectFromJson() {
        TestResult result = new TestResult();
        Value value = interop.toGuestObjectFromJson(result.toString());
        assertThat(value, is((notNullValue())));
        assertFalse(value.isNull());
        assertFalse(value.isProxyObject());

        Map<String, Object> valueMap = value.as(TypeLiterals.MAP_STRING_OBJECT);
        assertThat(valueMap.get("id"), is((long) result.id));
        assertThat(valueMap.get("name"), is(result.name));
    }

    @Test
    public void testToGuestObjectFromByteBuffer() {
        ByteBuffer result = ByteBuffer.wrap(RandomUtils.nextBytes(20));
        Value value = interop.toGuestObjectFromByteBuffer(result);
        assertThat(value, is((notNullValue())));
        assertFalse(value.isNull());
        assertTrue(value.isBufferWritable());
        assertThat(value.toString(), startsWith("ArrayBuffer"));
    }

    private void checkValue(Value value) {
        assertThat(value, is((notNullValue())));
        assertFalse(value.isNull());
        assertThat(value.toString(), startsWith("Promise"));
    }

    public static class TestResult {

        private final int id;
        private final String name;

        public TestResult() {
            this.id = RandomUtils.nextInt(20, 50);
            this.name = RandomStringUtils.randomAlphanumeric(20);
        }

        public int getId() {
            return id;
        }

        public String getName() {
            return name;
        }

        @Override
        public String toString() {
            return Json.encode(this).orElseThrow(RuntimeException::new);
        }

        public JsonObject asJsonObject() {
            return JsonObject.mapFrom(this).get();
        }
    }
}
