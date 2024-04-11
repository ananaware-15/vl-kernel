package com.tracelink.dnp.sdk.polyglot;

public class CancellationTokenSource {
    private static final ThreadLocal<CancellationToken> CANCEL_TOKEN = new ThreadLocal<>();

    /**
     * Get the CancellationToken for the current thread.
     *
     * @return CancellationToken, or {@code null} if not set
     */
    public static CancellationToken getToken() {
        return CANCEL_TOKEN.get();
    }

    /**
     * Set the CancellationToken for the current thread.
     *
     * @param token - Token to set
     */
    public static void setToken(CancellationToken token) {
        CANCEL_TOKEN.set(token);
    }
}
