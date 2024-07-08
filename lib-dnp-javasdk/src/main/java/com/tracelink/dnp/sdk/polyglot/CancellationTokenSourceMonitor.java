package com.tracelink.dnp.sdk.polyglot;

public interface CancellationTokenSourceMonitor {

    /**
     * Callback for when a token is set in the CancellationTokenSource.
     *
     * @param token - Token that is being set
     */
    void setToken(CancellationToken token);

    /**
     * Callback for when a token is removed from the CancellationTokenSource.
     *
     * @param token - Token that is being removed
     */
    void removeToken(CancellationToken token);
}
