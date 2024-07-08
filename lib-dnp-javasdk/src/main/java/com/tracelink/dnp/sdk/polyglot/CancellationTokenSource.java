package com.tracelink.dnp.sdk.polyglot;

import java.util.Optional;

public class CancellationTokenSource {
    private static final ThreadLocal<CancellationToken> CANCEL_TOKEN = new ThreadLocal<>();
    private static CancellationTokenSourceMonitor monitor = null;

    /**
     * Set up a monitor to be notified when tokens are set and cleared.
     * Used by the unit tests.
     *
     * @param cancellationTokenSourceMonitor - Monitor
     */
    public static void setMonitor(CancellationTokenSourceMonitor cancellationTokenSourceMonitor) {
        monitor = cancellationTokenSourceMonitor;
    }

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
        Optional.ofNullable(monitor).ifPresent(m -> m.setToken(token));
    }

    /**
     * Remove the existing CancellationToken from the current thread.
     */
    public static void removeToken() {
        var token = CANCEL_TOKEN.get();
        CANCEL_TOKEN.remove();
        Optional.ofNullable(monitor).ifPresent(m -> m.removeToken(token));
    }
}
