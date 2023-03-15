package com.tracelink.dnp.sdk.polyglot;

import org.graalvm.polyglot.Source;
import org.junit.Test;

import java.nio.file.Path;

import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;

public class PolyglotSourceBuilderTest {

    private final Path rootDirectory = PolyglotTestBase.BASE_ROOT_DIRECTORY.resolve("polyglot/simple");

    @Test
    public void testBuildWithPath() {
        Path path = rootDirectory.resolve("main.js");
        PolyglotSource polyglotSource = PolyglotSource.builder()
                .withLanguage(Language.JavaScript)
                .withName(path.toString())
                .withPath(path)
                .withCached(true)
                .build();

        assertThat(polyglotSource, is(notNullValue()));
        assertThat(polyglotSource.getName(), is(path.toString()));
        assertThat(polyglotSource.getSimpleName(), is(path.getFileName().toString()));

        Source source = polyglotSource.getSource();
        assertThat(source, is(notNullValue()));
        assertThat(source.getLanguage(), is(Language.JavaScript.id()));
        assertThat(source.getName(), is(path.toString()));
        assertThat(source.getCharacters(), is(notNullValue()));
        assertThat(source.getCharacters().toString(), is(not(emptyOrNullString())));
    }

    @Test
    public void testBuildWithResource() {
        String filename = "console.js";
        String location = "/js/polyfill/" + filename;
        PolyglotSource polyglotSource = PolyglotSource.builder()
                .withLanguage(Language.JavaScript)
                .withResource(location)
                .build();

        assertThat(polyglotSource, is(notNullValue()));
        assertThat(polyglotSource.getName(), is(location));
        assertThat(polyglotSource.getSimpleName(), is(filename));

        Source source = polyglotSource.getSource();
        assertThat(source, is(notNullValue()));
        assertThat(source.getLanguage(), is(Language.JavaScript.id()));
        assertThat(source.getName(), is(location));
        assertThat(source.getCharacters(), is(notNullValue()));
        assertThat(source.getCharacters().toString(), is(not(emptyOrNullString())));
    }

    @Test(expected = IllegalArgumentException.class)
    public void testBuildNoLanguage() {
        PolyglotSource.builder()
                .withResource("/js/polyfill/console.js")
                .build();
    }
}
