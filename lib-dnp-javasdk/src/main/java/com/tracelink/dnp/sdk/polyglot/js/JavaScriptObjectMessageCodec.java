package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.sdk.graal.StructuredClone;
import io.vertx.core.buffer.Buffer;
import io.vertx.core.eventbus.MessageCodec;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.Value;

public class JavaScriptObjectMessageCodec implements MessageCodec<Object, Object> {

    private final String codecName;

    public JavaScriptObjectMessageCodec(String codecName) {
        this.codecName = codecName;
    }

    @Override
    public Object decodeFromWire(int pos, Buffer buffer) {
        int length = buffer.getInt(pos);
        pos += 4;

        if (length == 0) {
            return null;
        }

        byte bufferByte = buffer.getByte(pos);

        // encoded messages are expected not to be pretty printed
        if (bufferByte == '{') {
            return new JsonObject(buffer.getBuffer(pos, pos + length));
        }
        if (bufferByte == '[') {
            return new JsonArray(buffer.getBuffer(pos, pos + length));
        }

        throw new ClassCastException("type is not Object or Array");
    }

    @Override
    public String name() {
        return codecName;
    }

    @Override
    public byte systemCodecID() {
        return -1;
    }

    @Override
    public void encodeToWire(Buffer buffer, Object jsObject) {

        if (jsObject == null) {
            buffer.appendInt(0);
            return;
        }

        final Buffer encoded = Json.encodeToBuffer(StructuredClone.cloneObject(Value.asValue(jsObject)));

        buffer.appendInt(encoded.length());
        buffer.appendBuffer(encoded);
    }

    @Override
    public Object transform(Object jsObject) {

        if (jsObject == null) {
            return null;
        }

        return StructuredClone.cloneObject(Value.asValue(jsObject));
    }
}
