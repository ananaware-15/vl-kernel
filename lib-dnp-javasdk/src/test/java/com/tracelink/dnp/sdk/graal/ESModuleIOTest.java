package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.sdk.utils.JsUtils;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Path;
import java.util.Collections;

import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
public class ESModuleIOTest {

    private final Path rootDirectory = Path.of(JsUtils.getJarResourceFullPath("js/module-qe/"));
    private final Path validFile = rootDirectory.resolve("handlers/activityMessageHandler.js");
    private final Path invalidFile = rootDirectory.resolve("handlers/no-such-file.js");
    private ESModuleIO moduleIO;

    @Before
    public void beforeEach() {
        moduleIO = new ESModuleIO(rootDirectory.toString());
    }

    @Test
    public void testAdaptFileSuccess() {
        var resultTry = ESModuleIO.adaptFile(validFile.toString(), Collections.emptyList());
        assertThat(resultTry.isSuccess(), is(true));

        ESModuleIO.AdaptFileResult result = resultTry.get();
        assertThat(result.getName(), is(validFile.toString()));
        assertThat(result.getCharacters(), is(not(emptyOrNullString())));
        assertThat(result.getExports().size(), is(2));
        assertThat(result.getExports().get(0), is("handleMessage"));
        assertThat(result.getExports().get(1), is("doNothing"));
    }

    @Test
    public void testAdaptFileFailure() {
        var pair = ESModuleIO.adaptFile(invalidFile.toString(), Collections.emptyList());
        assertThat(pair.isSuccess(), is(false));
    }

    @Test
    public void testExistsSuccess() throws URISyntaxException {
        assertTrue(moduleIO.exists("file:" + validFile));
    }

    @Test
    public void testExistsFalse() throws URISyntaxException {
        assertFalse(moduleIO.exists("file:" + invalidFile));
    }

    @Test
    public void testParentSuccess() throws IOException, URISyntaxException {
        String uri = "file:" + rootDirectory.resolve("handlers");
        String parent = moduleIO.getParent(uri);
        assertThat(Path.of(parent), is(rootDirectory));
    }

    @Test(expected = IOException.class)
    public void testParentOutsideOfRoot() throws IOException, URISyntaxException {
        Path path = rootDirectory.getParent().resolve("module1/handlers");
        moduleIO.getParent("file:" + path);
    }

    @Test(expected = IOException.class)
    public void testParentNotFound() throws IOException, URISyntaxException {
        String uri = "file:" + rootDirectory.resolve("no-such-directory/no-such-file.js");
        moduleIO.getParent(uri);
    }

    @Test
    public void testReadFileSuccess() throws IOException, URISyntaxException {
        String uri = "file:" + validFile;
        String contents = moduleIO.readFile(uri);
        assertThat(contents, is(not(emptyOrNullString())));
    }

    @Test(expected = IOException.class)
    public void testReadFileOutsideOfRoot() throws IOException, URISyntaxException {
        Path path = rootDirectory.getParent().resolve("module1/handlers/handler1.js");
        moduleIO.readFile("file:" + path);
    }

    @Test(expected = IOException.class)
    public void testReadFileNotFound() throws IOException, URISyntaxException {
        String uri = "file:" + rootDirectory.resolve("no-such-directory/no-such-file.js");
        moduleIO.readFile(uri);
    }
}
