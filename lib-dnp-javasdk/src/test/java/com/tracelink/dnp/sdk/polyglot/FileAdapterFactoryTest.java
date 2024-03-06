package com.tracelink.dnp.sdk.polyglot;

import org.junit.Test;

import java.nio.file.Path;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.junit.Assert.assertThat;

public class FileAdapterFactoryTest {

    @Test
    public void testGetAdapterForFile() {
        Path path = Path.of("/tmp/path/to/file.js");
        FileAdapter fileAdapter = FileAdapterFactory.getAdapterForFile(path);
        assertThat(fileAdapter, is(notNullValue()));
        assertThat(fileAdapter.getLanguage(), is(Language.JavaScript));
    }
}
