package com.tracelink.dnp.sdk.context.js.rx;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.js.JsLanguageProvider;
import com.tracelink.dnp.utils.functional.Try;

import java.util.NoSuchElementException;
import java.util.concurrent.ConcurrentMap;

public class JavaScriptClientSourceCache {

    private final ConcurrentMap<String, SnippetEntity> sourceCache = Maps.newConcurrentMap();

    public JavaScriptClientSourceCache() {
    }

    /**
     * Load the given source code into cache, allowing future executions to be more efficient.
     *
     * @param context      - DNP context
     * @param cacheId      - Cache ID; if provided an existing cache entry is overwritten, if null or empty a new
     *                     entry is created
     * @param sourceCode   - The JavaScript source code to be executed
     * @param functionName - The JavaScript function name to be executed
     * @return The cache ID
     */
    public String cacheSourceCode(DnpContextRx context, String cacheId, String sourceCode, String functionName) {
        sourceCache.compute(cacheId, (cid, existingEntry) -> createEntity(context, sourceCode, functionName));
        return cacheId;
    }

    /**
     * Get the source from the cache.
     *
     * @param cacheId - Cache ID
     * @return The SnippetEntity corresponding to the cache ID
     */
    public SnippetEntity getFromCache(String cacheId) {
        return Try.ofNullable(sourceCache.get(cacheId))
                .orElseThrow(ex -> new NoSuchElementException("cacheId not found"));
    }

    /**
     * Returns {@code true} if source code with the given cache ID has been cached.
     *
     * @param cacheId - Cache ID
     * @return {@code true} if source code with the given cache ID has been cached; {@code false} otherwise
     */
    public boolean isCached(String cacheId) {
        return sourceCache.containsKey(cacheId);
    }

    /**
     * Remove an item from the cache.
     *
     * @param cacheId - Cache ID
     */
    public void removeFromCache(String cacheId) {
        sourceCache.remove(cacheId);
    }

    // For unit test only
    int cacheSize() {
        return sourceCache.size();
    }

    private static SnippetEntity createEntity(DnpContextRx context, String sourceCode, String functionName) {
        if (JsLanguageProvider.isUseNewJavaScript(context)) {
            return new JavaScriptSnippetEntity(sourceCode, functionName);
        } else {
            return new LegacySnippetEntity(sourceCode, functionName);
        }
    }
}
