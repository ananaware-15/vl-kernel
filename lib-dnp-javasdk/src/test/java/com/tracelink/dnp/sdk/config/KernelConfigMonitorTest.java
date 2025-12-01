package com.tracelink.dnp.sdk.config;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv12.CpuTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv12.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv12.MemoryTypeDefinition;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.reactivex.Completable;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.json.Json;
import org.apache.commons.lang3.RandomUtils;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.blankOrNullString;
import static org.hamcrest.Matchers.is;
import static org.hamcrest.Matchers.not;

@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Schedulers.class})
public class KernelConfigMonitorTest {

    private static ContextLogger logger;
    private final AtomicInteger callbackCount = new AtomicInteger(0);
    private String callbackId = null;
    private KernelConfigurationSettingsTypeDefinition lastConfig;

    @BeforeClass
    public static void beforeClass() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + KernelConfigMonitorTest.class.getSimpleName());
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        logger = UnitTestUtils.createUnitTestLogger(KernelConfigMonitorTest.class);
        TestUtils.setupThreading();
    }

    @AfterClass
    public static void afterClass() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + KernelConfigMonitorTest.class.getSimpleName());
        System.out.println("*************************************************************");
    }

    @After
    public void afterEach() {
        Optional.ofNullable(callbackId).ifPresent(KernelConfigMonitor::unregister);
        callbackId = null;
        callbackCount.set(0);
    }

    @Test
    public void testRegister() {
        callbackId = KernelConfigMonitor.register(this::onConfigChange);
        assertThat(callbackId, is(not(blankOrNullString())));

        Map<String, KernelConfigMonitor.OnConfigChange> registry =
                Whitebox.getInternalState(KernelConfigMonitor.class, "REGISTRY");
        assertThat(registry.containsKey(callbackId), is(true));
    }

    @Test
    public void testUnregister() {
        callbackId = KernelConfigMonitor.register(this::onConfigChange);
        assertThat(callbackId, is(not(blankOrNullString())));

        Map<String, KernelConfigMonitor.OnConfigChange> registry =
                Whitebox.getInternalState(KernelConfigMonitor.class, "REGISTRY");
        assertThat(registry.containsKey(callbackId), is(true));

        KernelConfigMonitor.unregister(callbackId);
        assertThat(registry.containsKey(callbackId), is(false));
        callbackId = null;
    }

    @Test
    public void testNotify() {
        callbackId = KernelConfigMonitor.register(this::onConfigChange);

        KernelConfigurationSettingsTypeDefinition config = createConfig();
        KernelConfigMonitor.notify(config);
        assertThat(callbackCount.get(), is(1));
        assertThat(lastConfig, is(config));

        // Notify with same config again, should not invoke callback
        KernelConfigMonitor.notify(config);
        assertThat(callbackCount.get(), is(1));
    }

    @Test
    public void testNotifyChange() {
        callbackId = KernelConfigMonitor.register(this::onConfigChange);

        KernelConfigurationSettingsTypeDefinition config = createConfig();
        KernelConfigMonitor.notify(config);
        assertThat(callbackCount.get(), is(1));
        assertThat(lastConfig, is(config));

        // Change the config and notify again
        config = createConfig();
        KernelConfigMonitor.notify(config);
        assertThat(callbackCount.get(), is(2));
        assertThat(lastConfig, is(config));
    }

    private Completable onConfigChange(KernelConfigurationSettingsTypeDefinition config) {
        return Completable.fromAction(() -> {
            logger.info("onConfigChange: " + Json.encode(config));
            lastConfig = config;
            callbackCount.incrementAndGet();
        });
    }

    private KernelConfigurationSettingsTypeDefinition createConfig() {
        int maxHeap = RandomUtils.nextInt(0, 100);
        int cpu = RandomUtils.nextInt(100, 5000);
        int memory = RandomUtils.nextInt(1000, 10000);
        return new KernelConfigurationSettingsTypeDefinition()
                .withCpu(new CpuTypeDefinition().withDefaultcpu(cpu + "m"))
                .withMemory(new MemoryTypeDefinition().withDefaultMemory(memory + "Mi"))
                .withMemoryPercentForMaxHeap(maxHeap);
    }
}
