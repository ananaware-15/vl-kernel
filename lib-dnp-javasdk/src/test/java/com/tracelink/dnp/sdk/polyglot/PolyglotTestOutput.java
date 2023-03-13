package com.tracelink.dnp.sdk.polyglot;

import java.io.ByteArrayOutputStream;
import java.nio.charset.StandardCharsets;

public class PolyglotTestOutput extends ByteArrayOutputStream {

    public void write(String text) {
        byte[] bytes = text.getBytes(StandardCharsets.UTF_8);
        write(bytes, 0, bytes.length);
    }

    @Override
    public synchronized String toString() {
        return new String(toByteArray(), StandardCharsets.UTF_8).replace("\r\n", "\n");
    }
}
