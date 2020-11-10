package com.tracelink.dnp.sdk.graal.module;

import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.nio.file.Path;

import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.notNullValue;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.Assert.assertThat;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*", "javax.net.ssl.*"})
public class FilesystemFolderTest {

    private static final String ROOT = "target/classes/com/tracelink/dnp/sdk";
    private static String workingDirectory;
    private Folder rootFolder;

    @BeforeClass
    public static void beforeAll() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + FilesystemFolderTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        workingDirectory = Path.of(".").toAbsolutePath().normalize().toString();
    }

    @AfterClass
    public static void afterAll() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + FilesystemFolderTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        rootFolder = FilesystemFolder.create(ROOT);
        assertThat(rootFolder, is(notNullValue()));
    }

    @Test
    public void testCreate() {
        String path = String.join("/", workingDirectory, ROOT) + "/";
        assertThat(rootFolder.getPath(), is(path));
        assertThat(rootFolder.getParent(), is(nullValue()));
    }

    @Test
    public void testGetFolderShallow() {
        Folder graal = rootFolder.getFolder("graal");
        assertThat(graal, is(notNullValue()));

        String path = String.join("/", workingDirectory, ROOT, "graal") + "/";
        assertThat(graal.getPath(), is(path));
        assertThat(graal.getParent(), is(rootFolder));
    }

    @Test
    public void testGetFolderDeep() {
        Folder pool = rootFolder.getFolder("graal/pool");
        assertThat(pool, is(notNullValue()));

        String path = String.join("/", workingDirectory, ROOT, "graal", "pool") + "/";
        assertThat(pool.getPath(), is(path));

        // Parent should be the the folder for "graal"
        Folder graal = rootFolder.getFolder("graal");
        assertThat(pool.getParent().getPath(), is(graal.getPath()));
    }
}
