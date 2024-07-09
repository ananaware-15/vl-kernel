package com.tracelink.dnp.sdk.polyglot.js;

import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.Context;
import org.graalvm.polyglot.Value;
import org.junit.Before;
import org.junit.Test;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Instant;
import java.util.Arrays;
import java.util.stream.Collectors;

import static org.hamcrest.Matchers.instanceOf;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;

public class JavaScriptStructuredCloneTest {

    private static final String LANG = "js";
    private JavaScriptStructuredClone structuredClone;

    @Before
    public void beforeEach() {
        structuredClone = new JavaScriptStructuredClone();
    }

    @Test
    public void testNull() {
        Object clone = structuredClone.cloneObject(null);
        assertThat(clone, is(nullValue()));

        Value value = Value.asValue(null);
        clone = structuredClone.cloneObject(value);
        assertThat(clone, is(nullValue()));
    }

    @Test
    public void testNumber() {
        int val = 5;
        Object clone = structuredClone.cloneObject(Value.asValue(val));
        assertThat(clone, is(instanceOf(Number.class)));
        assertThat(clone, is(val));
    }

    @Test
    public void testBoolean() {
        boolean val = true;
        Object clone = structuredClone.cloneObject(Value.asValue(val));
        assertThat(clone, is(val));
    }

    @Test
    public void testString() {
        String val = "testString";
        Object clone = executeAndClone("'" + val + "'");
        assertThat(clone, is(val));
    }

    @Test
    public void testInstant() {
        String dateTime = "2024-02-21T19:51:24.878Z";
        Object clone = executeAndClone("new Date('" + dateTime + "')");
        assertThat(clone, is(instanceOf(Instant.class)));
        assertThat(clone, is(Instant.parse(dateTime)));
    }

    @Test
    public void testObject() {
        JsonObject test = new JsonObject().put("foo", "bar");
        Object clone = executeAndClone(test.toString());
        assertThat(clone, is(test));
    }

    @Test
    public void testArray() {
        JsonArray test = new JsonArray().add(1).add(2).add(3);
        Object clone = executeAndClone(test.toString());
        assertThat(clone, is(test));
    }

    @Test
    public void testInt8Array() {
        byte[] test = "test".getBytes();
        Object clone = executeAndClone("Int8Array.from(" + Arrays.toString(test) + ")");
        assertThat(clone, is(instanceOf(ByteBuffer.class)));
        assertThat(((ByteBuffer) clone).array(), is(test));
    }

    @Test
    public void testUint8Array() {
        // TODO: Uncomment below when TL-29686 is fixed
        //byte[] test = { (byte)0x00, (byte)0x5A, (byte)0xA5, (byte)0xFF };
        byte[] test = "test".getBytes();
        Object clone = executeAndClone("Uint8Array.from(" + Arrays.toString(test) + ")");
        assertThat(clone, is(instanceOf(ByteBuffer.class)));
        assertThat(((ByteBuffer) clone).array(), is(test));
    }

    @Test
    public void testInt16Array() {
        short[] test = { 0x0, 0x1, 0x0FFF, 0x7FFF };
        Object clone = executeAndClone("Int16Array.from(" + Arrays.toString(test) + ")");
        ByteBuffer bb = allocateByteBuffer(test.length, 2);
        for (short value : test) {
            bb.putShort(value);
        }
        assertThat(clone, is(instanceOf(ByteBuffer.class)));
        assertThat(((ByteBuffer) clone).array(), is(bb.array()));
    }

    @Test
    public void testUint16Array() {
        short[] test = { 0x0, 0x1, 0x0FFF, 0x7FFF, (short) 0x8000, (short) 0xFFFF };
        Object clone = executeAndClone("Uint16Array.from(" + Arrays.toString(test) + ")");
        ByteBuffer bb = allocateByteBuffer(test.length, 2);
        for (short value : test) {
            bb.putShort(value);
        }
        assertThat(clone, is(instanceOf(ByteBuffer.class)));
        assertThat(((ByteBuffer) clone).array(), is(bb.array()));
    }

    @Test
    public void testInt32Array() {
        int[] test = { 0x0, 0x1, 0x0FFFFFFF, 0x5A5AA5A5, 0x7FFFFFFF };
        Object clone = executeAndClone("Int32Array.from(" + Arrays.toString(test) + ")");
        ByteBuffer bb = allocateByteBuffer(test.length, 4);
        for (int value : test) {
            bb.putInt(value);
        }
        assertThat(clone, is(instanceOf(ByteBuffer.class)));
        assertThat(((ByteBuffer) clone).array(), is(bb.array()));
    }

    @Test
    public void testUint32Array() {
        int[] test = { 0x0, 0x1, 0x0FFFFFFF, 0x7FFFFFFF, (int) 0x80000000, (int) 0xA5A55A5A, (int) 0xFFFFFFFF };
        Object clone = executeAndClone("Uint32Array.from(" + Arrays.toString(test) + ")");
        ByteBuffer bb = allocateByteBuffer(test.length, 4);
        for (int value : test) {
            bb.putInt(value);
        }
        assertThat(clone, is(instanceOf(ByteBuffer.class)));
        assertThat(((ByteBuffer) clone).array(), is(bb.array()));
    }

    @Test
    public void testFloat32Array() {
        float[] test = { 0.0f, 1.0f, Float.MIN_VALUE, Float.MAX_VALUE };
        Object clone = executeAndClone("Float32Array.from(" + Arrays.toString(test) + ")");
        ByteBuffer bb = allocateByteBuffer(test.length, 4);
        for (float value : test) {
            bb.putFloat(value);
        }
        assertThat(clone, is(instanceOf(ByteBuffer.class)));
        assertThat(((ByteBuffer) clone).array(), is(bb.array()));
    }

    @Test
    public void testFloat64Array() {
        double[] test = { 0.0, 1.0, Double.MIN_VALUE, Double.MAX_VALUE };
        Object clone = executeAndClone("Float64Array.from(" + Arrays.toString(test) + ")");
        ByteBuffer bb = allocateByteBuffer(test.length, 8);
        for (double value : test) {
            bb.putDouble(value);
        }
        assertThat(clone, is(instanceOf(ByteBuffer.class)));
        assertThat(((ByteBuffer) clone).array(), is(bb.array()));
    }

    @Test
    public void testBigInt64Array() {
        long[] test = { 0, 1, Long.MIN_VALUE, Long.MAX_VALUE };
        String values = Arrays.stream(test).mapToObj(i -> i + "n").collect(Collectors.joining(","));
        Object clone = executeAndClone("BigInt64Array.from([" + values + "])");
        ByteBuffer bb = allocateByteBuffer(test.length, 8);
        for (long value : test) {
            bb.putLong(value);
        }
        assertThat(clone, is(instanceOf(ByteBuffer.class)));
        assertThat(((ByteBuffer) clone).array(), is(bb.array()));
    }

    @Test
    public void testError() {
        String message = "This is only a test";
        Object clone = executeAndClone("new Error('" + message + "')");
        assertThat(clone, is(instanceOf(Throwable.class)));
        Throwable ex = (Throwable) clone;
        assertThat(ex.getMessage(), is(message));
    }

    private Context createContext() {
        return Context.newBuilder(LANG)
                .option("engine.WarnInterpreterOnly", "false")
                .build();
    }

    private Object executeAndClone(String returnVal) {
        try (Context context = createContext()) {
            String src = String.format("(function() { return %s; })", returnVal);
            Value val = context.eval(LANG, src).execute();
            return structuredClone.cloneObject(val);
        }
    }

    private static ByteBuffer allocateByteBuffer(int length, int elementSize) {
        return ByteBuffer.allocate(length * elementSize).order(ByteOrder.LITTLE_ENDIAN);
    }
}
