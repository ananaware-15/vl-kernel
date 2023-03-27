package com.tracelink.dnp.sdk.context.js.rx;

import com.google.common.collect.Maps;
import com.tracelink.dnp.sdk.graal.ESModuleIO;
import com.tracelink.dnp.sdk.graal.GraalSource;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Collections;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.ConcurrentMap;

import static com.tracelink.dnp.sdk.graal.ESModuleIO.adaptSource;
import static com.tracelink.dnp.sdk.utils.JsUtils.CODE_NAME;

public class JavaScriptClientSourceCache {

    private final ConcurrentMap<String, CacheEntry> sourceCache = Maps.newConcurrentMap();

    public JavaScriptClientSourceCache() {
    }

    /**
     * Load the given source code into cache, allowing future executions to be more efficient.
     *
     * @param cacheId      - Cache ID; if provided an existing cache entry is overwritten, if null or empty a new
     *                     entry is created
     * @param sourceCode   - The JavaScript source code to be executed
     * @param functionName - The JavaScript function name to be executed
     * @return The cache ID
     */
    public String cacheSourceCode(String cacheId, String sourceCode, String functionName) {
        sourceCache.compute(cacheId, (cid, existingEntry) -> {
            var code = adaptSource(sourceCode, Collections.singletonList(functionName))
                    .map(ESModuleIO.AdaptSourceResult::getCharacters)
                    .orElse("");

            GraalSource existingSource = Optional.ofNullable(existingEntry)
                    .map(CacheEntry::getSource)
                    .orElse(null);

            GraalSource newSource = GraalSource.builder()
                    .withName(CODE_NAME)
                    .withCharacters(code)
                    .withCached(true)
                    .withInternal(true)
                    .withExports(Collections.singletonList(functionName))
                    .build(existingSource);

            CacheEntry cacheEntry = Optional.ofNullable(existingEntry).orElse(new CacheEntry());
            return cacheEntry.withFunctionName(functionName).withSource(newSource);
        });

        return cacheId;
    }

    /**
     * Get the source from the cache.
     *
     * @param cacheId - Cache ID
     * @return Pair of Graal Source and the name of the function entry point
     */
    public Pair<GraalSource, String> getFromCache(String cacheId) {
        return Try.ofNullable(sourceCache.get(cacheId))
                .map(entry -> Pair.of(entry.getSource(), entry.getFunctionName()))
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

    private static class CacheEntry {
        private GraalSource source;
        private String functionName;

        public GraalSource getSource() {
            return source;
        }

        public CacheEntry withSource(GraalSource source) {
            this.source = source;
            return this;
        }

        public String getFunctionName() {
            return functionName;
        }

        public CacheEntry withFunctionName(String functionName) {
            this.functionName = functionName;
            return this;
        }
    }
}
