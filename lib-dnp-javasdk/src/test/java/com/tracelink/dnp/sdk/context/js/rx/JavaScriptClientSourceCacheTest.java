package com.tracelink.dnp.sdk.context.js.rx;

import com.tracelink.dnp.sdk.graal.GraalSource;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.NoSuchElementException;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.blankOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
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
        Pair<GraalSource, String> pair = sourceCache.getFromCache(cacheId);
        assertThat(pair, is(notNullValue()));
        assertThat(pair.getLeft(), is(notNullValue()));
        assertThat(pair.getRight(), is(functionName));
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
