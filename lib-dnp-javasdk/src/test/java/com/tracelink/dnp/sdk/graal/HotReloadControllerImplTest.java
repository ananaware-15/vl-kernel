package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.sdk.polyglot.RestrictedFileSystem;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.FileContentsChangeMessage;
import com.tracelink.dnp.sdk.utils.CountDownLatchHelper;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.sdk.utils.VerticleMessengerBuilder;
import com.tracelink.dnp.sdk.utils.VertxHelper;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.io.FileUtils;
import org.graalvm.polyglot.Value;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.IntStream;

import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({FeatureToggleClient.class, Schedulers.class})
public class HotReloadControllerImplTest {

    private static final String TARGET_FOLDER = "target/unit-test/FileMonitorTest";
    private static final String LIBRARY_NAME = "@tracelink/unittest";
    private static final String TARGET_DIRECTORY = Path.of(TARGET_FOLDER).toAbsolutePath().toString();
    private static final Path SCRIPT_LOCATION = Path.of("src/test/resources/js/hotreload/success.js");
    private static final Path FAIL_SCRIPT_LOCATION = Path.of("src/test/resources/js/hotreload/failure.js");
    private static final int ENTITY_COUNT = 3;
    private static final String FILENAME_FORMAT = "my-file-%d.js";
    private static final CountDownLatchHelper FILE_CONTENTS_LATCH_HELPER = new CountDownLatchHelper(1);
    private static final CountDownLatchHelper ENTITY_LATCH_HELPER = new CountDownLatchHelper(ENTITY_COUNT);
    private static VerticleMessenger messenger;

    private final AtomicInteger onChangeCount = new AtomicInteger();
    private final AtomicInteger noopCount = new AtomicInteger();
    private final AtomicInteger fileContentsChange = new AtomicInteger();
    private final AtomicReference<String> fileContentsChangeName = new AtomicReference<>();
    private HotReloadControllerImpl controller;
    private GraalContext graalContext;
    private String subId;
    private ModuleContext moduleContext;

    @BeforeClass
    public static void beforeAll() throws IOException {
        TestUtils.setupMicrometerMetrics();

        Files.createDirectories(Path.of(TARGET_FOLDER, "node_modules", LIBRARY_NAME).toAbsolutePath());
        messenger = VerticleMessengerBuilder.builder().build(HotReloadControllerImplTest.class);
    }

    @AfterClass
    public static void afterAll() {
        FileUtils.deleteQuietly(new File(TARGET_DIRECTORY));
        messenger.close();
        VertxHelper.close();
    }

    @SuppressWarnings("unchecked")
    @Before
    public void beforeEach() {
        PowerMockito.mockStatic(FeatureToggleClient.class);
        PowerMockito.when(FeatureToggleClient.check(anyString(), anyBoolean(), any(DnpContextRx.class))).thenReturn(false);

        FILE_CONTENTS_LATCH_HELPER.reset();
        ENTITY_LATCH_HELPER.reset();
        onChangeCount.set(0);
        noopCount.set(0);
        fileContentsChange.set(0);
        fileContentsChangeName.set(null);

        List<JsEntity> jsEntities = JsEntitySet.newInstance();
        IntStream.range(0, ENTITY_COUNT)
                .mapToObj(i -> String.format("path/to/file/" + FILENAME_FORMAT, i))
                .map(relativeName -> Path.of(TARGET_DIRECTORY, relativeName))
                .map(name -> createEntity(name.toString()))
                .forEach(jsEntities::add);

        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
        DnpContextRx contextRx = PowerMockito.mock(DnpContextRx.class);
        PowerMockito.when(contextRx.log()).thenReturn(logger);

        DnpContextJs contextJs = PowerMockito.mock(DnpContextJs.class);
        PowerMockito.when(contextJs.log()).thenReturn(logger);
        PowerMockito.when(contextJs.contextRx()).thenReturn(contextRx);

        graalContext = PowerMockito.mock(GraalContext.class);
        PowerMockito.when(graalContext.eval(any(GraalSource.class))).thenReturn(Value.asValue("{}"));

        ReferencedObject<GraalContext> referencedObject = PowerMockito.mock(ReferencedObject.class);
        PowerMockito.when(referencedObject.data()).thenReturn(graalContext);

        GenericReferencedObjectPool<GraalContext> pool = PowerMockito.mock(GenericReferencedObjectPool.class);
        PowerMockito.when(pool.borrowObject()).thenReturn(Try.success(referencedObject));

        moduleContext = ModuleContext.builder().build();
        MetricRegistry metricRegistry = new MetricRegistry(moduleContext);
        ModuleCollection.addItems(moduleContext, metricRegistry);

        ApplicationCoordinator coordinator = ApplicationCoordinator.builder()
                .withFileSystem(new RestrictedFileSystem(logger, Path.of(TARGET_DIRECTORY)))
                .withLogger(logger)
                .withMessenger(messenger)
                .withMetricRegistry(metricRegistry)
                .withModuleContext(moduleContext)
                .withVertx(VertxHelper.getVertx())
                .build()
                .get();

        controller = HotReloadControllerImpl.builder()
                .withContext(contextJs)
                .withJsEntities(jsEntities)
                .withMessenger(messenger)
                .withRootDirectory(TARGET_DIRECTORY)
                .withApplicationCoordinator(coordinator)
                .withPoolSupplier(name -> pool)
                .build()
                .get();
        controller.enable(true);

        subId = messenger.subscribe(VerticleTopic.FILE_CONTENTS_CHANGE, data ->
                Completable.fromAction(() -> {
                    FileContentsChangeMessage message = FileContentsChangeMessage.fromData(data);
                    fileContentsChange.getAndIncrement();
                    fileContentsChangeName.set(message.getFilename());
                    FILE_CONTENTS_LATCH_HELPER.countDown();
                }));
    }

    @After
    public void afterEach() {
        controller.shutdown();
        messenger.unsubscribe(subId);
        ModuleCollection.removeAll(moduleContext);
    }

    @Test
    public void testWriteFile() throws IOException {
        String relativeName = String.format("path/to/file/" + FILENAME_FORMAT, 0);
        String contents = Files.readString(SCRIPT_LOCATION);

        // Write file
        controller.writeFile(relativeName, contents, false)
                .test()
                .assertNoErrors();

        // Read it back
        Path target = Path.of(TARGET_DIRECTORY, relativeName);
        String read = Files.readString(target);
        assertThat(read, is(contents));

        // Verify FILE_CONTENTS_CHANGE was sent
        verifyOnFileChange(target, true);
    }

    @Test
    public void testWriteFileInvalidName() {
        // Don't allow paths that try to escape root directory
        String relativeName = "../../myFileName.js";
        String contents = "file contents";

        controller.writeFile(relativeName, contents, false)
                .test()
                .assertError(BadRequestException.class)
                .assertError(ex -> ex.getMessage().equals("File not found [" + relativeName + "]"));

        // Don't allow non-JavaScript files to be overwritten
        controller.writeFile("myFileName.class", contents, false)
                .test()
                .assertError(BadRequestException.class)
                .assertError(ex -> ex.getMessage().equals("File type not supported [.class]"));
    }

    @Test
    public void testWriteFileBadCode() throws IOException {
        PowerMockito.when(graalContext.eval(any(GraalSource.class))).thenThrow(new RuntimeException("expected"));

        String relativeName = String.format("path/to/file/" + FILENAME_FORMAT, ENTITY_COUNT + 1);
        String contents = Files.readString(FAIL_SCRIPT_LOCATION);

        // Write file
        controller.writeFile(relativeName, contents, false)
                .test()
                .assertError(BadRequestException.class)
                .assertError(ex -> ex.getMessage().startsWith(HotReloadControllerImpl.VERIFY_MSG));
    }

    @Test
    public void testWriteLibraryFile() throws IOException {
        String relativeName = String.format("/path/to/file/" + FILENAME_FORMAT, 0);
        String contents = Files.readString(SCRIPT_LOCATION);

        // Write file
        controller.writeLibraryFile(LIBRARY_NAME, relativeName, contents, false)
                .test()
                .assertNoErrors();

        // Read it back
        Path target = Path.of(TARGET_DIRECTORY, "node_modules", LIBRARY_NAME, relativeName);
        String read = Files.readString(target);
        assertThat(read, is(contents));

        // Verify FILE_CONTENTS_CHANGE was sent
        verifyOnFileChange(target, false);
    }

    @Test
    public void testWriteLibraryInvalidLibrary() throws IOException {
        String relativeName = String.format("path/to/file/" + FILENAME_FORMAT, ENTITY_COUNT + 1);
        String contents = Files.readString(SCRIPT_LOCATION);
        String libName = LIBRARY_NAME + "foo";

        // Write file
        controller.writeLibraryFile(libName, relativeName, contents, false)
                .test()
                .assertError(BadRequestException.class)
                .assertError(ex -> ex.getMessage().contains(libName))
                .assertError(ex -> ex.getMessage().contains("not found"));
    }

    @Test
    public void testWriteLibraryInvalidParams() {
        controller.writeLibraryFile("", null, "", false)
                .test()
                .assertError(BadRequestException.class)
                .assertError(ex -> ex.getMessage().equals("Library name, file name, and contents required"));
    }

    @Test
    public void testWriteLibraryInvalidVendor() throws IOException {
        String relativeName = String.format("path/to/file/" + FILENAME_FORMAT, ENTITY_COUNT + 1);
        String contents = Files.readString(SCRIPT_LOCATION);

        // Write file
        controller.writeLibraryFile("@badvendor/sneakylib", relativeName, contents, false)
                .test()
                .assertError(BadRequestException.class)
                .assertError(ex -> ex.getMessage().equals("Unsupported library vendor"));
    }

    @Test
    public void testWriteLibraryBadCode() throws IOException {
        PowerMockito.when(graalContext.eval(any(GraalSource.class))).thenThrow(new RuntimeException("expected"));

        String relativeName = String.format("/path/to/file/" + FILENAME_FORMAT, ENTITY_COUNT + 1);
        String contents = Files.readString(FAIL_SCRIPT_LOCATION);

        // Write file
        controller.writeLibraryFile(LIBRARY_NAME, relativeName, contents, false)
                .test()
                .assertError(BadRequestException.class)
                .assertError(ex -> ex.getMessage().startsWith(HotReloadControllerImpl.VERIFY_MSG));
    }

    @Test
    public void testDisable() throws Exception {
        controller.enable(false);

        String relativeName = String.format("path/to/file/" + FILENAME_FORMAT, ENTITY_COUNT + 1);
        String contents = Files.readString(SCRIPT_LOCATION);

        // Write file
        controller.writeFile(relativeName, contents, false)
                .test()
                .assertError(BadRequestException.class)
                .assertError(ex -> ex.getMessage().contains(HotReloadControllerImpl.DISABLED_MSG));

        // Write library file
        controller.writeLibraryFile(LIBRARY_NAME, relativeName, contents, false)
                .test()
                .assertError(BadRequestException.class)
                .assertError(ex -> ex.getMessage().contains(HotReloadControllerImpl.DISABLED_MSG));
    }

    private void verifyOnFileChange(Path target, boolean expectNoop) {
        assertTrue(FILE_CONTENTS_LATCH_HELPER.await());
        assertTrue(ENTITY_LATCH_HELPER.await());

        assertThat(fileContentsChange.get(), is(1));
        assertThat(fileContentsChangeName.get(), is(target.toString()));

        assertThat(onChangeCount.get(), is(ENTITY_COUNT));
        assertThat(noopCount.get(), is(expectNoop ? 1 : 0));
    }

    private JsEntity createEntity(String name) {
        return new HotReloadControllerJsEntity(name, onChangeCount, noopCount);
    }

    private static class HotReloadControllerJsEntity extends JsEntity {

        private final AtomicInteger onChangeCount;
        private final AtomicInteger noopCount;

        HotReloadControllerJsEntity(String name, AtomicInteger onChangeCount, AtomicInteger noopCount) {
            super(name, Collections.emptyList());
            this.name = name;
            this.onChangeCount = onChangeCount;
            this.noopCount = noopCount;
        }

        @Override
        public boolean onFileChange(String filename, ContextLogger logger) {
            onChangeCount.incrementAndGet();
            ENTITY_LATCH_HELPER.countDown();
            return filename.equals(this.name);
        }

        @Override
        public Completable performNOOP(GenericReferencedObjectPool<GraalContext> contextPool,
                                       DnpContextJs dnpContextJs) {
            noopCount.incrementAndGet();
            return Completable.complete();
        }

        @Override
        void reloadSourceFile(ContextLogger logger) {
            // Do nothing
        }
    }
}
