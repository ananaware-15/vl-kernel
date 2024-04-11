package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.sdk.polyglot.CancellationToken;
import org.junit.Test;

import java.util.concurrent.CompletableFuture;

import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;

public class JavaScriptCancellationTokenTest {

    @Test
    public void testComplete() {
        CompletableFuture<String> future = new CompletableFuture<>();
        CancellationToken token = new JavaScriptCancellationToken(future);
        assertFalse(token.isCancelled());

        future.complete("success");
        assertFalse(token.isCancelled());
    }

    @Test
    public void testCancel() {
        CompletableFuture<String> future = new CompletableFuture<>();
        CancellationToken token = new JavaScriptCancellationToken(future);
        assertFalse(token.isCancelled());

        future.completeExceptionally(new Exception("Expected"));
        assertTrue(token.isCancelled());
    }
}
