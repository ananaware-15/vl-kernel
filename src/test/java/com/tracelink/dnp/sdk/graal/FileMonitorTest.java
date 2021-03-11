package com.tracelink.dnp.sdk.graal;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.utils.functional.Try;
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
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.Matchers.is;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*", "javax.management.*"})
@PrepareForTest({Schedulers.class})
public class FileMonitorTest {

    private static final Path targetDirectory = Paths.get("target/unit-test/FileMonitorTest").toAbsolutePath();

    private final long timerId = 12345L;
    private Handler<Long> fileMonitorPoller;
    private Path filePath;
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

        // Init monitor
        ModuleContext moduleContext = ModuleContext.builder().withDeployedAt(targetDirectory.toString()).build();
        ContextLogger logger = UnitTestUtils.createUnitTestLogger(getClass());
        fileMonitor = FileMonitor.builder()
                .withVertx(vertx)
                .withRootDirectory(moduleContext.getDeployedAt())
                .withLogger(logger)
                .build()
                .orElseThrow(ex -> ex);

        fileMonitor.enable(true);
    }

    @After
    public void afterEach() {
        fileMonitor.shutdown();
    }

    @Test
    public void testNotify() throws IOException {

        // Setup notification
        AtomicInteger triggerCount = new AtomicInteger();
        fileMonitor.notifyOnUpdate(filePath.toString(), triggerCount::incrementAndGet);

        // Update file
        Files.writeString(filePath, "Another hello");

        // Manually trigger (this will pick up the update
        triggerVertxPeriodic();

        // Verify callback was invoked
        assertThat(triggerCount.get(), is(1));
    }

    @Test
    public void testMultipleUpdates() throws IOException {

        // Setup notification
        AtomicInteger triggerCount = new AtomicInteger();
        fileMonitor.notifyOnUpdate(filePath.toString(), triggerCount::incrementAndGet);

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
    }

    private void triggerVertxPeriodic() {
        // Need to manually wait 2 seconds for the WatchService to poll
        Optional.ofNullable(fileMonitorPoller)
                .ifPresent(poller -> poller.handle(0L));
        Try.run(() -> Thread.sleep(100));
    }
}
