package com.tracelink.dnp.sdk.polyglot;

import org.junit.Test;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;

public class PolyglotExecutorBuilderTest {

    @Test
    public void testBuild() {
        PolyglotExecutor executor = PolyglotExecutor.builder().withLanguage(Language.JavaScript).build();
        assertThat(executor, is(notNullValue()));
    }

    @Test(expected = IllegalArgumentException.class)
    public void testBuildNoLanguage() {
        PolyglotExecutor.builder().build();
    }
}
