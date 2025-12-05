/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.consume;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv12.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv12.MpfConfigurationSettingTypeDefinition;
import com.tracelink.dnp.sdk.config.KernelConfigMonitor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.sqs.MPFSqsClient;
import com.tracelink.dnp.sdk.utils.TestUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.wv.utils.util.Guid;
import io.micrometer.core.instrument.Counter;
import io.reactivex.Completable;
import io.vertx.reactivex.core.Vertx;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.reflect.Whitebox;

import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

import static com.tracelink.dnp.sdk.context.ContextTestHelper.mockFeatureToggleClient;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.APP_NAME;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.TL_902_DISABLE_MPFMESSAGE_THROTTLING;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.whenNew;

/**
 * Test class for MPFMessagePipelineManagerRegistry.
 * <p>
 * Create 11AUG2023
 *
 * @author astucki
 */
@RunWith(PowerMockRunner.class)
@PrepareForTest({ClassLoader.class, Runtime.class, MPFMessagePipelineManagerRegistry.class, KernelConfigMonitor.class,
        FeatureToggleClient.class, MPFSqsClient.class})
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
public class MPFMessagePipelineManagerRegistryTest {

    private static ContextLogger contextLogger;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", MPFMessagePipelineManagerRegistryTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        contextLogger = UnitTestUtils.createUnitTestLogger(MPFMessagePipelineManagerRegistryTest.class);
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", MPFMessagePipelineManagerRegistryTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        Counter counter = PowerMockito.mock(Counter.class);
        MetricRegistry metricRegistry = PowerMockito.mock(MetricRegistry.class);

        when(metricRegistry.counter(anyString(), anyList())).thenReturn(counter);
        when(metricRegistry.counter(anyString(), anyMap())).thenReturn(counter);
        whenNew(MetricRegistry.class).withAnyArguments().thenReturn(metricRegistry);
    }

    @After
    public void afterEach() {
        Whitebox.setInternalState(MPFMessagePipelineManagerRegistry.getInstance(), "tlMessagePipelineManagers",
                new ConcurrentHashMap<String, TLMessagePipelineManager>());
    }

    @Test
    public void handleKernelConfigChangeTest() {
        assertTrue(MPFMessagePipelineManagerRegistry.getInstance().messageConsumptionEnabled());

        KernelConfigurationSettingsTypeDefinition config1 = new KernelConfigurationSettingsTypeDefinition()
                .withMpfConfigurationSetting(new MpfConfigurationSettingTypeDefinition()
                        .withEnableMessageConsumption(false));

        KernelConfigMonitor.notify(config1);
        TestUtils.sleep(1000);

        assertFalse(MPFMessagePipelineManagerRegistry.getInstance().messageConsumptionEnabled());

        KernelConfigurationSettingsTypeDefinition config2 = new KernelConfigurationSettingsTypeDefinition()
                .withMpfConfigurationSetting(new MpfConfigurationSettingTypeDefinition()
                        .withEnableMessageConsumption(true));
        KernelConfigMonitor.notify(config2);
        TestUtils.sleep(1000);

        assertTrue(MPFMessagePipelineManagerRegistry.getInstance().messageConsumptionEnabled());

        //Cover last case with no change
        KernelConfigurationSettingsTypeDefinition config3 = new KernelConfigurationSettingsTypeDefinition()
                .withMpfConfigurationSetting(new MpfConfigurationSettingTypeDefinition()
                        .withEnableMessageConsumption(true));
        KernelConfigMonitor.notify(config3);
        TestUtils.sleep(1000);

        assertTrue(MPFMessagePipelineManagerRegistry.getInstance().messageConsumptionEnabled());
    }

    @Test
    public void getTlMessagePipelineManagerTest() throws Exception {
        String appName = "test-app";
        try {
            MPFMessagePipelineManagerRegistry.getInstance().getTlMessagePipelineManager(appName);
            fail();
        } catch (IllegalStateException e) {
            assertEquals("No TLMessagePipelineManager found for app: " + appName, e.getMessage());
        }

        ModuleContext moduleContext = mock(ModuleContext.class);
        when(moduleContext.getApplicationName()).thenReturn(appName);
        MPFMessagePipelineManagerRegistry.getInstance().addPipelineManagerForApp(moduleContext,
                mock(ContextLogger.class), mock(Vertx.class), mock(TLMessageHandlerRegistry.class));

        assertNotNull(MPFMessagePipelineManagerRegistry.getInstance().getTlMessagePipelineManager(appName));
    }

    @Test
    public void checkAndUpdateSizeTest() {
        MPFMessagePipelineManagerRegistry registry = MPFMessagePipelineManagerRegistry.getInstance();
        boolean processRecord = registry.checkAndUpdateSize(500, "version1-app", contextLogger, null);
        assertTrue(processRecord);
        assertEquals(500, registry.computeTotalUsedPayloadSize());
        processRecord = registry.checkAndUpdateSize(Runtime.getRuntime().maxMemory(), "version2-app", contextLogger, null);
        assertFalse(processRecord);
        processRecord = registry.checkAndUpdateSize(5000, "version3-app", contextLogger, null);
        assertTrue(processRecord);
        assertEquals(5500, registry.computeTotalUsedPayloadSize());
        registry.removeMessageFromQueue("version1-app");
        assertEquals(5000, registry.computeTotalUsedPayloadSize());
        registry.removeMessageFromQueue("version3-app");
        assertEquals(0, registry.computeTotalUsedPayloadSize());
    }

    @Test
    public void checkAndUpdateSizeTest_ThrottlingDisabled() {
        MPFMessagePipelineManagerRegistry registry = MPFMessagePipelineManagerRegistry.getInstance();

        // Simulate throttling disabled by feature flag
        mockFeatureToggleClient();
        DnpContextRx context = mock(DnpContextRx.class);
        PowerMockito.when(FeatureToggleClient.check(eq(TL_902_DISABLE_MPFMESSAGE_THROTTLING), anyBoolean(), any(DnpContextRx.class)))
                .thenReturn(true);

        // Process message 1 of size 500 bytes
        boolean processRecord = registry.checkAndUpdateSize(500, "version1-app", contextLogger, context);
        assertTrue(processRecord);
        assertEquals(500, registry.computeTotalUsedPayloadSize());

        // Process message 2 of size equal to available runtime memory
        long runtimeMemory = Runtime.getRuntime().maxMemory();
        processRecord = registry.checkAndUpdateSize(runtimeMemory, "version2-app", contextLogger, context);
        assertTrue(processRecord);
        assertEquals(500 + runtimeMemory, registry.computeTotalUsedPayloadSize()); // unrealistic case, we'd get an OOM.

        // Process message 3 of size 5000 bytes
        processRecord = registry.checkAndUpdateSize(5000, "version3-app", contextLogger, context);
        assertTrue(processRecord);
        assertEquals(5500 + runtimeMemory, registry.computeTotalUsedPayloadSize());

        // Remove messages from the queue one by one
        registry.removeMessageFromQueue("version1-app");
        assertEquals(runtimeMemory + 5000, registry.computeTotalUsedPayloadSize());
        registry.removeMessageFromQueue("version2-app");
        assertEquals(5000, registry.computeTotalUsedPayloadSize());
        registry.removeMessageFromQueue("version3-app");
        assertEquals(0, registry.computeTotalUsedPayloadSize());
    }

    @Test
    public void testGetMaxConfiguredMemory() {
        MPFMessagePipelineManagerRegistry registry = MPFMessagePipelineManagerRegistry.getInstance();

        // Mock the fetching of runtime memory total
        final long maxMemory = 1000L;
        final int defaultPercent = MPFMessagePipelineManagerRegistry.DEFAULT_MAX_MESSAGE_MEMORY_PERCENTAGE;

        PowerMockito.mockStatic(Runtime.class);
        Runtime runtime = mock(Runtime.class);
        when(runtime.maxMemory()).thenReturn(maxMemory);
        PowerMockito.when(Runtime.getRuntime()).thenReturn(runtime);

        PowerMockito.mockStatic(KernelConfigMonitor.class);

        // Assert default max memory percentage is 20.
        assertEquals((long) (maxMemory * (defaultPercent / 100.0)), registry.getMaxConfiguredMemory());

        // Assert that it remains 20 if kernelConfig.mpfConfig.messageMemoryConsumptionPercentage is null.
        KernelConfigMonitor.notify(new KernelConfigurationSettingsTypeDefinition()
                .withMpfConfigurationSetting(new MpfConfigurationSettingTypeDefinition()));
        assertEquals((long) (maxMemory * (defaultPercent / 100.0)), registry.getMaxConfiguredMemory());

        // Assert that it takes its value from mfpConfig.
        Whitebox.setInternalState(registry, "mpfConfig",
                new MpfConfigurationSettingTypeDefinition()
                        .withMessageMemoryConsumptionPercentage(40));
        assertEquals((long) (maxMemory * (40 / 100.0)), registry.getMaxConfiguredMemory());

        // Assert that it is limited to a max of 100 percent.
        Whitebox.setInternalState(registry, "mpfConfig",
                new MpfConfigurationSettingTypeDefinition()
                        .withMessageMemoryConsumptionPercentage(110));
        assertEquals(maxMemory, registry.getMaxConfiguredMemory());
    }

    @Test
    public void testUpdateModuleContexts() throws Exception {
        String appName = APP_NAME + "-testUpdateModuleContexts";
        MPFMessagePipelineManagerRegistry registry = MPFMessagePipelineManagerRegistry.getInstance();
        ModuleContext originalModuleContext = mock(ModuleContext.class);
        String manifestId = Guid.type1();
        when(originalModuleContext.getApplicationName()).thenReturn(appName);
        when(originalModuleContext.getManifestId()).thenReturn(manifestId);

        registry.addPipelineManagerForApp(originalModuleContext, mock(ContextLogger.class), mock(Vertx.class),
                mock(TLMessageHandlerRegistry.class));

        ModuleContext newModuleContext = mock(ModuleContext.class);
        when(newModuleContext.getApplicationName()).thenReturn(appName);
        String newManifestId = Guid.type1();
        when(newModuleContext.getManifestId()).thenReturn(newManifestId);

        registry.updateModuleContexts(List.of(newModuleContext));
        TLMessagePipelineManager manager = registry.getTlMessagePipelineManager(appName);
        assertFalse(manager.isModuleContextStale());
        assertEquals(newManifestId, manager.getModuleContext().getManifestId());
    }

    @Test
    public void testUpdateModuleContextsMCStillDeployed() {
        String appName = APP_NAME + "-testUpdateModuleContextsMCStillDeployed";
        MPFMessagePipelineManagerRegistry registry = MPFMessagePipelineManagerRegistry.getInstance();
        ModuleContext originalModuleContext = mock(ModuleContext.class);
        String manifestId = Guid.type1();
        when(originalModuleContext.getApplicationName()).thenReturn(appName);
        when(originalModuleContext.getManifestId()).thenReturn(manifestId);

        registry.addPipelineManagerForApp(originalModuleContext, mock(ContextLogger.class), mock(Vertx.class),
                mock(TLMessageHandlerRegistry.class));

        ModuleContext newModuleContext = mock(ModuleContext.class);
        when(newModuleContext.getApplicationName()).thenReturn(appName);
        String newManifestId = Guid.type1();
        when(newModuleContext.getManifestId()).thenReturn(newManifestId);

        registry.updateModuleContexts(List.of(newModuleContext, originalModuleContext));
        TLMessagePipelineManager manager = registry.getTlMessagePipelineManager(appName);
        assertFalse(manager.isModuleContextStale());
        assertEquals(manifestId, manager.getModuleContext().getManifestId());
    }

    @Test
    public void testUpdateModuleContextManifestRedeployed() {
        String appName = APP_NAME + "-testUpdateModuleContextsManifestRedeployed";
        MPFMessagePipelineManagerRegistry registry = MPFMessagePipelineManagerRegistry.getInstance();
        ModuleContext originalModuleContext = mock(ModuleContext.class);
        String manifestId = Guid.type1();
        when(originalModuleContext.getApplicationName()).thenReturn(appName);
        when(originalModuleContext.getManifestId()).thenReturn(manifestId);

        registry.addPipelineManagerForApp(originalModuleContext, mock(ContextLogger.class), mock(Vertx.class),
                mock(TLMessageHandlerRegistry.class));

        ModuleContext newModuleContext = mock(ModuleContext.class);
        when(newModuleContext.getApplicationName()).thenReturn(appName);
        String newManifestId = new String(manifestId); // same manifest id
        when(newModuleContext.getManifestId()).thenReturn(newManifestId);

        TLMessagePipelineManager manager = registry.getTlMessagePipelineManager(appName);
        manager.markModuleContextAsStale(true);
        assertTrue(manager.isModuleContextStale());

        registry.updateModuleContexts(List.of(newModuleContext, originalModuleContext));
        assertFalse(manager.isModuleContextStale());
        assertEquals(manifestId, manager.getModuleContext().getManifestId());
        assertFalse(manager.isModuleContextStale());
    }

    @Test
    public void testUpdateModuleContextsNoActiveManifests() throws Exception {
        String appName = APP_NAME + "-testUpdateModuleContextsNoActiveManifests";
        MPFMessagePipelineManagerRegistry registry = MPFMessagePipelineManagerRegistry.getInstance();
        ModuleContext originalModuleContext = mock(ModuleContext.class);
        String manifestId = Guid.type1();
        when(originalModuleContext.getApplicationName()).thenReturn(appName);
        when(originalModuleContext.getManifestId()).thenReturn(manifestId);

        registry.addPipelineManagerForApp(originalModuleContext, mock(ContextLogger.class), mock(Vertx.class),
                mock(TLMessageHandlerRegistry.class));

        ModuleContext newModuleContext = mock(ModuleContext.class);
        when(newModuleContext.getApplicationName()).thenReturn(APP_NAME);
        String newManifestId = Guid.type1();
        when(newModuleContext.getManifestId()).thenReturn(newManifestId);

        registry.updateModuleContexts(List.of(newModuleContext));
        TLMessagePipelineManager manager = registry.getTlMessagePipelineManager(appName);
        assertTrue(manager.isModuleContextStale());
        assertEquals(manifestId, manager.getModuleContext().getManifestId());
    }

    @Test
    public void testDeploymentFinishedInError() {
        Set<String> appNames = Set.of("app1", "app2");
        MPFMessagePipelineManagerRegistry testRegistry = MPFMessagePipelineManagerRegistry.getInstance();
        Map<String, TLMessagePipelineManager> oldMap = Whitebox.getInternalState(testRegistry, "tlMessagePipelineManagers");
        TLMessagePipelineManager pipelineManager1 = mock(TLMessagePipelineManager.class);
        when(pipelineManager1.disable()).thenReturn(Completable.complete());
        TLMessagePipelineManager pipelineManager3 = mock(TLMessagePipelineManager.class);
        when(pipelineManager3.disable()).thenReturn(Completable.complete());
        ContextLogger logger = mock(ContextLogger.class);
        when(pipelineManager1.getContextLogger()).thenReturn(logger);
        Map<String, TLMessagePipelineManager> pipelineManagerMap = new ConcurrentHashMap<>();
        pipelineManagerMap.put("app1", pipelineManager1);
        pipelineManagerMap.put("app3", pipelineManager3);
        Whitebox.setInternalState(testRegistry, "tlMessagePipelineManagers", pipelineManagerMap);

        testRegistry.handleDeploymentFinishedInError(appNames, new Exception()).blockingAwait();

        verify(pipelineManager1).disable();
        verify(pipelineManager1).setDeploymentErrorShutdown();
        verify(pipelineManager3, never()).disable();
        Whitebox.setInternalState(testRegistry, "tlMessagePipelineManagers", oldMap);
    }

    @Test
    public void testShutdown() {
        MPFMessagePipelineManagerRegistry testRegistry = MPFMessagePipelineManagerRegistry.getInstance();
        TLMessagePipelineManager pipelineManager1 = mock(TLMessagePipelineManager.class);
        when(pipelineManager1.stopAndCancelTimers()).thenReturn(Completable.complete());
        TLMessagePipelineManager pipelineManager2 = mock(TLMessagePipelineManager.class);
        when(pipelineManager2.stopAndCancelTimers()).thenReturn(Completable.complete());
        Map<String, TLMessagePipelineManager> pipelineManagerMap = new ConcurrentHashMap<>();
        pipelineManagerMap.put("app1", pipelineManager1);
        pipelineManagerMap.put("app3", pipelineManager2);
        Whitebox.setInternalState(testRegistry, "tlMessagePipelineManagers", pipelineManagerMap);

        testRegistry.shutdown().test().assertNoErrors();

        verify(pipelineManager1).stopAndCancelTimers();
        verify(pipelineManager2).stopAndCancelTimers();
    }
}