package com.tracelink.dnp.sdk.context.js.rx;

import com.tracelink.dnp.polyglot.Language;
import com.tracelink.dnp.polyglot.PolyglotConstants;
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

    @Test
    public void testGetFunctionName() {
        JavaScriptSnippetEntity entity = new JavaScriptSnippetEntity(CONTENTS, FUNCTION_NAME);
        assertThat(entity.getFunctionName(), is(FUNCTION_NAME));
    }

    @Test
    public void testBuildSource() {
        JavaScriptSnippetEntity entity = new JavaScriptSnippetEntity(CONTENTS, FUNCTION_NAME);
        var source = entity.buildSource(null);
        assertThat(source, is(notNullValue()));
        assertThat(source.getLanguage(), is(Language.JavaScript));
        assertThat(source.getName(), is(PolyglotConstants.POLYGLOT_CODE_SOURCE_NAME));
        assertThat(source.getSimpleName(), is("CUSTOM_SCRIPT"));
        assertThat(source.getExports(), is(notNullValue()));
        assertThat(source.getExports().size(), is(1));
        assertThat(source.getExports().get(0), is(FUNCTION_NAME));
        assertThat(source.getSource(), is(notNullValue()));
        String expectedContents = String.format("%s\nmodule.exports = { \n  %s: %s\n}\n", CONTENTS, FUNCTION_NAME, FUNCTION_NAME);
        assertThat(source.getSource().getCharacters(), is(expectedContents));
    }

    @Test
    public void testDecodeResponse() {
        JavaScriptSnippetEntity entity = new JavaScriptSnippetEntity(CONTENTS, FUNCTION_NAME);
        String response = "This is the response";
        assertThat(entity.decodeResponse(response), is(response));
    }
}
