package com.tracelink.dnp.sdk.context.js.rx;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.sdk.context.js.JsLanguageProvider;
import com.tracelink.dnp.utils.functional.Try;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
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
import static org.mockito.ArgumentMatchers.any;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({JsLanguageProvider.class})
public class JavaScriptClientSourceCacheTest {

    private final String sourceCode = Try.of(() ->
            Files.readString(Paths.get("src/test/resources/js/entity/asyncExecute.js"))).get();
    private final String functionName = "handleEvent";
    private final DnpContextRx context = PowerMockito.mock(DnpContextRx.class);

    @Test
    public void testCacheSourceCode() {
        testCacheSourceCode(true);
    }

    @Test
    public void testCacheSourceCodeLegacy() {
        testCacheSourceCode(false);
    }

    private void testCacheSourceCode(boolean isUseNew) {
        setupLanguageProviderMock(isUseNew);
        JavaScriptClientSourceCache sourceCache = new JavaScriptClientSourceCache();
        assertThat(sourceCache, is(notNullValue()));

        // Load source code into cache
        String cacheId = sourceCache.cacheSourceCode(context, uuid(), sourceCode, functionName);
        assertThat(cacheId, is(not(blankOrNullString())));
        assertThat(sourceCache.cacheSize(), is(1));

        // Overwrite existing cache entry
        String newId = sourceCache.cacheSourceCode(context, cacheId, sourceCode, functionName);
        assertThat(newId, is(cacheId));
        assertThat(sourceCache.cacheSize(), is(1));
    }

    @Test
    public void testGetFromCache() {
        testGetFromCache(true);
    }

    @Test
    public void testGetFromCacheLegacy() {
        testGetFromCache(false);
    }

    private void testGetFromCache(boolean isUseNew) {
        setupLanguageProviderMock(isUseNew);
        JavaScriptClientSourceCache sourceCache = new JavaScriptClientSourceCache();
        assertThat(sourceCache, is(notNullValue()));

        // Load source code into cache
        String cacheId = sourceCache.cacheSourceCode(context, uuid(), sourceCode, functionName);
        assertThat(cacheId, is(not(blankOrNullString())));
        assertThat(sourceCache.cacheSize(), is(1));

        // Get it back
        SnippetEntity entity = sourceCache.getFromCache(cacheId);
        assertThat(entity, is(notNullValue()));
        assertThat(entity.buildSource(null), is(notNullValue()));
        assertThat(entity.getFunctionName(), is(functionName));
    }

    @Test(expected = NoSuchElementException.class)
    public void testGetFromCacheMissing() {
        JavaScriptClientSourceCache sourceCache = new JavaScriptClientSourceCache();
        assertThat(sourceCache, is(notNullValue()));

        sourceCache.getFromCache(uuid());
    }

    @Test
    public void testIsCachedAndRemove() {
        setupLanguageProviderMock(true);

        JavaScriptClientSourceCache sourceCache = new JavaScriptClientSourceCache();
        assertThat(sourceCache, is(notNullValue()));

        // Load source code into cache
        String cacheId = sourceCache.cacheSourceCode(context, uuid(), sourceCode, functionName);
        assertThat(cacheId, is(not(blankOrNullString())));
        assertThat(sourceCache.isCached(cacheId), is(true));

        // Remove from cache
        sourceCache.removeFromCache(cacheId);
        assertThat(sourceCache.isCached(cacheId), is(false));
    }

    private void setupLanguageProviderMock(boolean isUseNew) {
        PowerMockito.mockStatic(JsLanguageProvider.class);
        PowerMockito.when(JsLanguageProvider.isUseNewJavaScript(any(DnpContextRx.class))).thenReturn(isUseNew);
    }
}
