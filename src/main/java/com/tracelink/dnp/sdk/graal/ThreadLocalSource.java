package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.utils.functional.Try;
import org.graalvm.polyglot.Source;

public class ThreadLocalSource {
    private static final ThreadLocal<Source> SOURCE = new ThreadLocal<>();

    public static void set(Source source) {
        SOURCE.set(source);
    }

    public static Try<Source> get() {
        return Try.ofNullable(SOURCE.get());
    }
}
