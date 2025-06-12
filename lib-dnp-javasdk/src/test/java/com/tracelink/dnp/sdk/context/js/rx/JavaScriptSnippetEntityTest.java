package com.tracelink.dnp.sdk.context.js.rx;

import org.junit.Test;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.junit.MatcherAssert.assertThat;

public class JavaScriptSnippetEntityTest {

    private static final String CONTENTS = "function doWork() { return ''; }";
    private static final String FUNCTION_NAME = "doWork";

    /**
     * By default, sources are not cached, so calling buildSource() twice should produce two different source objects.
     */
    @Test
    public void testBuildSourceNotCached() {
        JavaScriptSnippetEntity entity = new JavaScriptSnippetEntity(CONTENTS, FUNCTION_NAME);

        var source1 = entity.buildSource(null);
        assertThat(source1, is(notNullValue()));

        var source2 = entity.buildSource(null);
        assertThat(source2, is(notNullValue()));

        assertThat(source2, is(not(source1)));
    }

    /**
     * Turns on caching, which should produce the same source object whenever buildSource() is called.
     */
    @Test
    public void testBuildSourceCached() {
        JavaScriptSnippetEntity entity = new JavaScriptSnippetEntity(CONTENTS, FUNCTION_NAME, true);

        var source1 = entity.buildSource(null);
        assertThat(source1, is(notNullValue()));

        var source2 = entity.buildSource(null);
        assertThat(source2, is(notNullValue()));

        assertThat(source2, is(source1));
    }
}
