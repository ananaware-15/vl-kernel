package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.HotReloadConfigMessage;
import com.tracelink.dnp.sdk.utils.TestUtils;
import io.reactivex.Completable;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.Handler;
import io.vertx.core.Vertx;
import org.apache.commons.io.FileUtils;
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
import java.nio.file.Paths;
import java.util.Collections;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({Schedulers.class})
public class FileMonitorTest {

    private static final Path targetDirectory = Paths.get("target/unit-test/FileMonitorTest").toAbsolutePath();
    private static final VerticleMessenger MESSENGER = new VerticleMessenger();

    private final long timerId = 12345L;
    private final AtomicInteger triggerCount = new AtomicInteger();
    private final AtomicInteger noopCount = new AtomicInteger();
    private Handler<Long> fileMonitorPoller;
    private Path filePath;
    private HotReloadControllerImpl controller;
    private FileMonitor fileMonitor;

    @BeforeClass
    public static void beforeAll() throws IOException {
        Files.createDirectories(targetDirectory);
    }

    @AfterClass
    public static void afterAll() {
        FileUtils.deleteQuietly(new File(targetDirectory.toString()));
    }

    @Before
    public void beforeEach() throws Throwable {
        TestUtils.setupThreading();
        triggerCount.set(0);
        noopCount.set(0);

        // Setup mocks
        Vertx vertx = PowerMockito.mock(Vertx.class);
        PowerMockito.when(vertx.setPeriodic(anyLong(), any())).thenAnswer(inv -> {
            fileMonitorPoller = inv.getArgument(1);
            return timerId;
        });
        PowerMockito.when(vertx.cancelTimer(anyLong())).thenAnswer(inv -> {
            long id = inv.getArgument(0);
            assertThat(id, is(timerId));
            return null;
        });

        String filename = "./" + uuid() + "/testNotify.txt";
        filePath = targetDirectory.resolve(filename);

        // Create file
        Files.createDirectories(filePath.getParent());
        Files.createFile(filePath);
        Files.writeString(filePath, "Hello from FileMonitorTest");

        // Setup JsEntity
        JsEntity jsEntity = new FileMonitorJsEntity(filePath.normalize().toString(), triggerCount, noopCount);
        JsEntitySet jsEntities = new JsEntitySet();
        jsEntities.add(jsEntity);

        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
        DnpContextJs contextJs = PowerMockito.mock(DnpContextJs.class);
        PowerMockito.when(contextJs.log()).thenReturn(logger);

        controller = HotReloadControllerImpl.builder()
                .withContext(contextJs)
                .withJsEntities(jsEntities)
                .withMessenger(MESSENGER)
                .withRootDirectory(".")
                .withPoolSupplier((str) -> null)
                .build()
                .orElseThrow(ex -> ex);

        // Init monitor
        ModuleContext moduleContext = ModuleContext.builder().withDeployedAt(targetDirectory.toString()).build();
        fileMonitor = FileMonitor.builder()
                .withVertx(vertx)
                .withRootDirectory(moduleContext.getDeployedAt())
                .withLogger(logger)
                .withMessenger(MESSENGER)
                .build()
                .orElseThrow(ex -> ex);

        fileMonitor.enable(true);
    }

    @After
    public void afterEach() {
        controller.shutdown();
        fileMonitor.shutdown();
    }

    @Test
    public void testNotify() throws IOException {

        // Update file
        Files.writeString(filePath, "Another hello");

        // Manually trigger (this will pick up the update
        triggerVertxPeriodic();

        // Verify callback was invoked
        assertThat(triggerCount.get(), is(1));
        assertThat(noopCount.get(), is(1));
    }

    @Test
    public void testMultipleUpdates() throws IOException {

        // Update file
        Files.writeString(filePath, "Another hello");

        // Manually trigger (this will pick up the update
        triggerVertxPeriodic();

        // Update file again
        Files.writeString(filePath, "More hello");

        // Manually trigger (this will pick up the update
        triggerVertxPeriodic();

        // Verify callback was invoked
        assertThat(triggerCount.get(), is(2));
        assertThat(noopCount.get(), is(2));
    }

    @Test
    public void testHotReloadConfigChange() {
        HotReloadConfigMessage message = new HotReloadConfigMessage(false);
        MESSENGER.publish(VerticleTopic.HOT_RELOAD_CONFIG_CHANGE, message);
        assertThat(fileMonitor.getTaskId(), is(FileMonitor.INVALID_TASK_ID));

        message = new HotReloadConfigMessage(true);
        MESSENGER.publish(VerticleTopic.HOT_RELOAD_CONFIG_CHANGE, message);
        assertThat(fileMonitor.getTaskId(), is(not(FileMonitor.INVALID_TASK_ID)));
    }

    private void triggerVertxPeriodic() {
        Optional.ofNullable(fileMonitorPoller)
                .ifPresent(poller -> poller.handle(0L));
        TestUtils.sleep(100);
    }

    private static class FileMonitorJsEntity extends JsEntity {

        private final String sourceCodeLocation;
        private final AtomicInteger triggerCount;
        private final AtomicInteger noopCount;

        FileMonitorJsEntity(String sourceCodeLocation, AtomicInteger triggerCount, AtomicInteger noopCount) {
            super(sourceCodeLocation, Collections.emptyList());
            this.sourceCodeLocation = sourceCodeLocation;
            this.triggerCount = triggerCount;
            this.noopCount = noopCount;
            this.name = "";
        }

        @Override
        public boolean onFileChange(String filename, ContextLogger logger) {
            if (filename.equals(sourceCodeLocation)) {
                triggerCount.incrementAndGet();
            }

            return true;
        }

        @Override
        public Completable performNOOP(GenericReferencedObjectPool<GraalContext> contextPool, DnpContextJs dnpContextJs) {
            noopCount.incrementAndGet();
            return Completable.complete();
        }
    }
}
