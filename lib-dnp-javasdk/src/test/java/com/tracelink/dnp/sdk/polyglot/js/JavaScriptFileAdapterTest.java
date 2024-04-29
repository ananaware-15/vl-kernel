package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.sdk.polyglot.AdaptFileResult;
import com.tracelink.dnp.sdk.polyglot.FileAdapter;
import org.junit.Before;
import org.junit.Test;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;

import static org.hamcrest.Matchers.containsString;
import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertThat;

public class JavaScriptFileAdapterTest {

    private static final Path ROOT_DIRECTORY = Path.of("target/test-classes/polyglot/fileadapter").toAbsolutePath();
    private FileAdapter fileAdapter;

    @Before
    public void beforeEach() {
        fileAdapter = new JavaScriptFileAdapter();
    }

    @Test
    public void testAdaptImportExport() throws IOException {
        Path file = ROOT_DIRECTORY.resolve("eventHandler.js");
        String fileContents = Files.readString(file);
        AdaptFileResult result = fileAdapter.adaptFile(fileContents, Collections.singletonList("handleEvent"));
        assertThat(result.getContent(), is(not(emptyOrNullString())));
        assertThat(result.getContent(), containsString("const Worker = require('./worker').Worker;"));
        assertThat(result.getExports().size(), is(2));
        assertThat(result.getExports().get(0), is("preRegister"));
        assertThat(result.getExports().get(1), is("handleEvent"));
    }

    @Test
    public void testAdaptImportNoExport() throws IOException {
        Path file = ROOT_DIRECTORY.resolve("handlerNoExports.js");
        String fileContents = Files.readString(file);
        AdaptFileResult result = fileAdapter.adaptFile(fileContents, Arrays.asList("handleEvent", "foo"));
        assertThat(result.getContent(), is(not(emptyOrNullString())));
        assertThat(result.getContent(), containsString("const Worker = require('./worker').Worker;"));
        assertThat(result.getContent(), containsString("module.exports = {"));
        assertThat(result.getExports().size(), is(1));
        assertThat(result.getExports().get(0), is("handleEvent"));
    }

    @Test
    public void testAdaptImportSingleClassExport() throws IOException {
        Path file = ROOT_DIRECTORY.resolve("classSingleExport.js");
        String fileContents = Files.readString(file);
        AdaptFileResult result = fileAdapter.adaptFile(fileContents, Arrays.asList("handleEvent", "foo"));
        assertThat(result.getContent(), is(not(emptyOrNullString())));
        assertThat(result.getContent(), containsString("module.exports = FeatureToggleClient"));
        assertThat(result.getContent(), not(containsString("module.exports = {")));
        assertThat(result.getExports().size(), is(1));
        assertThat(result.getExports().get(0), is("FeatureToggleClient"));
    }
}
