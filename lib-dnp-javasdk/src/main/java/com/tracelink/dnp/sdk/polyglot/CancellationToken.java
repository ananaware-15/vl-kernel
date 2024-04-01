package com.tracelink.dnp.sdk.polyglot;

public interface CancellationToken {

    /**
     * Gets whether cancellation has been requested for this token.
     *
     * @return True if cancellation has been requested; false otherwise
     */
    boolean isCancelled();

    /**
     * Request cancel on this token with exception.
     *
     * @param exception - Reason token is being canceled
     */
    void cancel(Throwable exception);
}
