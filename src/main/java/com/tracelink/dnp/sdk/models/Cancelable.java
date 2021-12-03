package com.tracelink.dnp.sdk.models;

import java.io.Closeable;
import java.io.IOException;

public interface Cancelable extends Closeable {

    @Override
    default void close() throws IOException {
        close(false);
    }

    void close(boolean cancelIfExecuting) throws IOException;
}
