package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.sdk.polyglot.CancellationToken;

import java.util.concurrent.CompletableFuture;

public class JavaScriptCancellationToken implements CancellationToken {

    private final CompletableFuture<?> future;

    /**
     * Construct new JavaScriptCancellationToken.
     *
     * @param future - CompletableFuture to wrap
     */
    JavaScriptCancellationToken(CompletableFuture<?> future) {
        this.future = future;
    }

    /**
     * Gets whether cancellation has been requested for this token.
     *
     * @return True if cancellation has been requested; false otherwise
     */
    @Override
    public boolean isCancelled() {
        return future.isCompletedExceptionally() || future.isCancelled();
    }

    /**
     * Request cancel on this token with exception.
     *
     * @param exception - Reason token is being canceled
     */
    @Override
    public void cancel(Throwable exception) {
        future.completeExceptionally(exception);
    }
}
