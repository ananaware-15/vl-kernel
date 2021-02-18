package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.LocalFileSystem;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.file.FileSystem;
import org.junit.Before;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.io.File;
import java.io.IOException;
import java.net.URISyntaxException;
import java.nio.file.Path;

import static org.hamcrest.Matchers.emptyOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
public class ESModuleIOTest {

    private final FileSystem fileSystem = new LocalFileSystem();
    private final Path rootDirectory = Path.of(JsUtils.getJarResourceFullPath("js/module-qe/"));
    private final Path validFile = rootDirectory.resolve("handlers/activityMessageHandler.js");
    private final Path invalidFile = rootDirectory.resolve("handlers/no-such-file.js");
    private ESModuleIO moduleIO;

    @Before
    public void beforeEach() {
        moduleIO = new ESModuleIO(fileSystem, rootDirectory.toString());
    }

//    @Test
//    public void testAdaptFileSuccess() {
//        var file = ESModuleIO.adaptFile(validFile.toString(), null, null);
//        assertThat(file.isSuccess(), is(true));
//        assertThat(file.get().getAbsolutePath(), is(validFile.toString()));
//    }
//
//    @Test
//    public void testAdaptFileFailure() {
//        Try<File> file = ESModuleIO.adaptFile(invalidFile.toString());
//        assertThat(file.isSuccess(), is(false));
//    }
//
//    @Test
//    public void testExistsSuccess() throws URISyntaxException {
//        assertTrue(moduleIO.exists("file:" + validFile));
//    }
//
//    @Test
//    public void testExistsFalse() throws URISyntaxException {
//        assertFalse(moduleIO.exists("file:" + invalidFile));
//    }
//
//    @Test
//    public void testParentSuccess() throws IOException, URISyntaxException {
//        String uri = "file:" + rootDirectory.resolve("handlers");
//        String parent = moduleIO.getParent(uri);
//        assertThat(Path.of(parent), is(rootDirectory));
//    }
//
//    @Test(expected = IOException.class)
//    public void testParentOutsideOfRoot() throws IOException, URISyntaxException {
//        Path path = rootDirectory.getParent().resolve("module1/handlers");
//        moduleIO.getParent("file:" + path);
//    }
//
//    @Test(expected = IOException.class)
//    public void testParentNotFound() throws IOException, URISyntaxException {
//        String uri = "file:" + rootDirectory.resolve("no-such-directory");
//        moduleIO.getParent(uri);
//    }
//
//    @Test
//    public void testReadFileSuccess() throws IOException, URISyntaxException {
//        String uri = "file:" + validFile;
//        String contents = moduleIO.readFile(uri);
//        assertThat(contents, is(not(emptyOrNullString())));
//    }
//
//    @Test(expected = IOException.class)
//    public void testReadFileOutsideOfRoot() throws IOException, URISyntaxException {
//        Path path = rootDirectory.getParent().resolve("module1/handlers/handler1.js");
//        moduleIO.readFile("file:" + path);
//    }

    @Test(expected = IOException.class)
    public void testReadFileNotFound() throws IOException, URISyntaxException {
        String uri = "file:" + rootDirectory.resolve("no-such-directory/no-such-file.js");
        moduleIO.readFile(uri);
    }
}
