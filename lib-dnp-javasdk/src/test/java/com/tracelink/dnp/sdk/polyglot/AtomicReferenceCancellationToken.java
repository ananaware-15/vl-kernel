package com.tracelink.dnp.sdk.polyglot;

import java.util.concurrent.atomic.AtomicReference;

public class AtomicReferenceCancellationToken implements CancellationToken {
    private final AtomicReference<Throwable> exRef;

    AtomicReferenceCancellationToken() {
        this(new AtomicReference<>());
    }

    AtomicReferenceCancellationToken(AtomicReference<Throwable> exRef) {
        this.exRef = exRef;
    }

    @Override
    public boolean isCancelled() {
        return exRef.get() != null;
    }

    @Override
    public void cancel(Throwable exception) {
        exRef.set(exception);
    }
}
