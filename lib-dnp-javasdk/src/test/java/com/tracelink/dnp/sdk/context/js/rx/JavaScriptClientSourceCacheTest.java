package com.tracelink.dnp.sdk.context.js.rx;

import com.tracelink.dnp.utils.functional.Try;
import org.junit.Test;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.NoSuchElementException;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.blankOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;

public class JavaScriptClientSourceCacheTest {

    private final String sourceCode = Try.of(() ->
            Files.readString(Paths.get("src/test/resources/js/entity/asyncExecute.js"))).get();
    private final String functionName = "handleEvent";

    @Test
    public void testCacheSourceCode() {
        JavaScriptClientSourceCache sourceCache = new JavaScriptClientSourceCache();
        assertThat(sourceCache, is(notNullValue()));

        // Load source code into cache
        String cacheId = sourceCache.cacheSourceCode(uuid(), sourceCode, functionName);
        assertThat(cacheId, is(not(blankOrNullString())));
        assertThat(sourceCache.cacheSize(), is(1));

        // Overwrite existing cache entry
        String newId = sourceCache.cacheSourceCode(cacheId, sourceCode, functionName);
        assertThat(newId, is(cacheId));
        assertThat(sourceCache.cacheSize(), is(1));
    }

    @Test
    public void testGetFromCache() {
        JavaScriptClientSourceCache sourceCache = new JavaScriptClientSourceCache();
        assertThat(sourceCache, is(notNullValue()));

        // Load source code into cache
        String cacheId = sourceCache.cacheSourceCode(uuid(), sourceCode, functionName);
        assertThat(cacheId, is(not(blankOrNullString())));
        assertThat(sourceCache.cacheSize(), is(1));

        // Get it back
        SnippetEntity entity = sourceCache.getFromCache(cacheId);
        assertThat(entity, is(notNullValue()));
        assertThat(entity.getFunctionName(), is(functionName));
        var source = entity.buildSource(null);
        assertThat(source, is(notNullValue()));

        // Get it again, should be the same instance
        SnippetEntity entity2 = sourceCache.getFromCache(cacheId);
        assertThat(entity2, is(entity));
        assertThat(entity2.buildSource(null), is(source));
    }

    @Test(expected = NoSuchElementException.class)
    public void testGetFromCacheMissing() {
        JavaScriptClientSourceCache sourceCache = new JavaScriptClientSourceCache();
        assertThat(sourceCache, is(notNullValue()));

        sourceCache.getFromCache(uuid());
    }

    @Test
    public void testIsCachedAndRemove() {
        JavaScriptClientSourceCache sourceCache = new JavaScriptClientSourceCache();
        assertThat(sourceCache, is(notNullValue()));

        // Load source code into cache
        String cacheId = sourceCache.cacheSourceCode(uuid(), sourceCode, functionName);
        assertThat(cacheId, is(not(blankOrNullString())));
        assertThat(sourceCache.isCached(cacheId), is(true));

        // Remove from cache
        sourceCache.removeFromCache(cacheId);
        assertThat(sourceCache.isCached(cacheId), is(false));
    }
}
