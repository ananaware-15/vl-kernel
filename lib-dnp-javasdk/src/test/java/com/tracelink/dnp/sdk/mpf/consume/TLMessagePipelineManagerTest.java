/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.consume;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.api.exceptions.MPFException;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoAppMessageInfoTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.MpfSqsConfigurationTypeDefinition;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.TLLauncher;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import com.tracelink.dnp.sdk.health.liveness.LivenessStatus;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.ParallelSqsConsumer;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.SqsPartitionQueueManager;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.sqs.MPFSqsClient;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.micrometer.core.instrument.Counter;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.observers.TestObserver;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.Schedulers;
import io.reactivex.schedulers.TestScheduler;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.reflect.Whitebox;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager.CONFIG_CHECK_INTERVAL_MS;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager.isPodShuttingDown;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.APP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.NUMBER_OF_CONSUMERS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.TOPIC;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getConsumerRecord;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockAppMessageInfo;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockMessagePipeline;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockMessagePipelineWithPCEnabled;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.CONSUMER_DEPLOYMENT_ERROR_SHUTDOWN_COUNTER;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.nullable;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.verifyPrivate;
import static org.powermock.api.mockito.PowerMockito.whenNew;

/**
 * Test class for TLMessagePipelineManager.
 * <p>
 * Create 29Apr2022
 *
 * @author astucki
 */
@RunWith(PowerMockRunner.class)
@PrepareForTest({TLMessagePipeline.class, VertxUtils.class, TLMessagePipelineManager.class,
        MPFMessagePipelineManagerRegistry.class, MPFSqsClient.class, Utils.class, LivenessManager.class,
        TLLauncher.class, ParallelSqsConsumer.class, SqsPartitionQueueManager.class})
public class TLMessagePipelineManagerTest extends MPFTestBaseHelper {

    private static MPFContextReqsCarrier contextReqs;

    private static TLMessagePipelineManager tlMessagePipelineManager;
    private static TLMessagePipelineManager powerMockTlMessagePipelineManager;
    private static MPFConfigRetriever mpfConfigRetriever;
    private TLMessagePipeline mockPipeline;
    private TLMessagePipeline mockPipeline2;
    private MPFMessagePipelineManagerRegistry pipelineManagerRegistry;
    private MPFSqsClient mpfSqsClient;
    private ParallelSqsConsumer parallelSqsConsumer;
    private SqsPartitionQueueManager sqsPartitionQueueManager;
    private Vertx vertx;

    private static final int MAX_SQS_POLL = 10;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", TLMessagePipelineManagerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", TLMessagePipelineManagerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        vertx = spy(VERTX);

        mockStatic(Utils.class);
        when(Utils.createStartUpLogger(anyString(), nullable(String.class), any(ModuleContext.class)))
                .thenReturn(UnitTestUtils.createUnitTestLogger(TLMessagePipelineManagerTest.class));

        moduleContext.getConfigMap().put("bypassHealthCheckPause", false);

        VertxUtils vertxUtils = mock(VertxUtils.class);
        mockStatic(VertxUtils.class);
        when(VertxUtils.getInstance()).thenReturn(vertxUtils);
        when(VertxUtils.getInstance().getVertx()).thenReturn(java.util.Optional.ofNullable(vertx));

        mpfConfigRetriever = Mockito.mock(MPFConfigRetriever.class);
        contextReqs = Mockito.mock(MPFContextReqsCarrier.class);
        when(contextReqs.allNotNull()).thenReturn(true);
        when(mpfConfigRetriever.getConfigForAppMessageInfo(anyString()))
                .thenReturn(Maybe.just(getMockAppMessageInfo()));

        PowerMockito.mockStatic(MPFConfigRetriever.class);
        when(MPFConfigRetriever.getInstance()).thenReturn(mpfConfigRetriever);

        mpfSqsClient = mock(MPFSqsClient.class);
        doReturn(Completable.complete()).when(mpfSqsClient).defineSqsQueues(anyList());
        whenNew(MPFSqsClient.class).withAnyArguments().thenReturn(mpfSqsClient);

        parallelSqsConsumer = mock(ParallelSqsConsumer.class);
        doNothing().when(parallelSqsConsumer).onMessageSentToSqs();
        doNothing().when(parallelSqsConsumer).stop();
        whenNew(ParallelSqsConsumer.class).withAnyArguments().thenReturn(parallelSqsConsumer);

        sqsPartitionQueueManager = mock(SqsPartitionQueueManager.class);
        doNothing().when(sqsPartitionQueueManager).stop();
        whenNew(SqsPartitionQueueManager.class).withAnyArguments().thenReturn(sqsPartitionQueueManager);

        tlMessagePipelineManager = spy(new TLMessagePipelineManager(moduleContext, vertx,
                new TLMessageHandlerRegistry()));
        powerMockTlMessagePipelineManager = PowerMockito.spy(new TLMessagePipelineManager(moduleContext, vertx,
                new TLMessageHandlerRegistry()));

        mockPipeline = mock(TLMessagePipeline.class);
        when(mockPipeline.start()).thenReturn(Completable.complete());
        when(mockPipeline.shutdown()).thenReturn(Completable.complete());
        when(mockPipeline.pollSqs()).thenReturn(Single.just(Collections.emptyList()));
        when(mockPipeline.pollSqsOnce()).thenReturn(Single.just(Collections.emptyList()));
        when(mockPipeline.getName()).thenReturn("Pipeline-one");
        when(mockPipeline.getConfig()).thenReturn(new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withMessagePipelineName("Pipeline-one")
                .withConsumerMaxPollRecords(15)
                .withMpfSqsConfiguration(new MpfSqsConfigurationTypeDefinition()
                        .withMpfSqsPollIntervalInMs(1000L)
                        .withMpfSqsResumeAfterEmptyPolls(3)));
        when(mockPipeline.getMaxNumberSqsMessages()).thenReturn(MAX_SQS_POLL);
        when(mockPipeline.resumeAllConsumers(any())).thenReturn(Completable.complete());
        when(mockPipeline.pauseAllConsumers(any())).thenReturn(Completable.complete());
        mockPipeline2 = mock(TLMessagePipeline.class);
        when(mockPipeline2.start()).thenReturn(Completable.complete());
        when(mockPipeline2.shutdown()).thenReturn(Completable.complete());
        when(mockPipeline2.getName()).thenReturn("Pipeline-two");
        when(mockPipeline2.getConfig()).thenReturn(new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withMessagePipelineName("Pipeline-two"));
        when(mockPipeline2.resumeAllConsumers(any())).thenReturn(Completable.complete());
        when(mockPipeline2.pauseAllConsumers(any())).thenReturn(Completable.complete());
        when(mockPipeline2.pollSqs()).thenReturn(Single.just(Collections.emptyList()));
        when(mockPipeline2.pollSqsOnce()).thenReturn(Single.just(Collections.emptyList()));
        PowerMockito.whenNew(TLMessagePipeline.class).withAnyArguments().thenReturn(mockPipeline, mockPipeline2);

        pipelineManagerRegistry = mock(MPFMessagePipelineManagerRegistry.class);
        when(pipelineManagerRegistry.messageConsumptionEnabled()).thenReturn(true);
        mockStatic(MPFMessagePipelineManagerRegistry.class);
        when(MPFMessagePipelineManagerRegistry.getInstance()).thenReturn(pipelineManagerRegistry);
    }

    @Test
    public void startPipelineManagerTest() {
        Completable[] completables = new Completable[5];
        for (int i = 0; i < 5; i++) {
            completables[i] = tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName());
        }

        Completable.mergeArray(completables).blockingAwait();

        verify(mpfConfigRetriever, times(1)).getConfigForAppMessageInfo(anyString());
        verify(tlMessagePipelineManager, times(5)).start(any(MPFContextReqsCarrier.class),
                anyString());
        assertTrue(tlMessagePipelineManager.isPausedForStartup());
    }

    @Test
    public void startAndStoreAfterStartupTest() throws Exception {
        PowerMockito.whenNew(TLMessagePipeline.class).withAnyArguments().thenReturn(mockPipeline);
        tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName()).test().assertNoErrors();

        verify(mpfConfigRetriever).getConfigForAppMessageInfo(anyString());
        verify(tlMessagePipelineManager).start(any(MPFContextReqsCarrier.class),
                anyString());
        assertTrue(tlMessagePipelineManager.isPausedForStartup());
        assertTrue(((AtomicBoolean) Whitebox.getInternalState(tlMessagePipelineManager, "deploymentInProgress", TLMessagePipelineManager.class)).get());

        tlMessagePipelineManager.resumePipelinesAfterDeployment().test().assertNoErrors();
        assertFalse(tlMessagePipelineManager.isPausedForStartup());

        ActionFetchAppMessageInfoAppMessageInfoTypeDef emptyAppMsgInfo = getMockAppMessageInfo();
        emptyAppMsgInfo.setMessagePipelineList(Collections.emptyList());
        int updatedNumberOfConsumers = NUMBER_OF_CONSUMERS - 1;

        when(mpfConfigRetriever.getConfigForAppMessageInfo(anyString()))
                .thenReturn(Maybe.just(MPFBaseUtil.getMockAppMessageInfo()))
                .thenReturn(Maybe.just(MPFBaseUtil.getMockAppMessageInfo().withMessagePipelineList(
                        List.of(MPFBaseUtil.getMockMessagePipeline().withNumberOfConsumers(updatedNumberOfConsumers)))))
                .thenReturn(Maybe.just(emptyAppMsgInfo));

        assertTrue(tlMessagePipelineManager.hasMessagePipelines());
        tlMessagePipelineManager.checkAndConfigChange("app").blockingAwait();

        assertTrue(tlMessagePipelineManager.hasMessagePipelines());
        verify(mockPipeline, times(2)).start();
        verify(mockPipeline, times(1)).clearPauseType(eq(TLMessagePipeline.PauseType.DEPLOYMENT));
        assertFalse(((AtomicBoolean) Whitebox.getInternalState(tlMessagePipelineManager, "deploymentInProgress", TLMessagePipelineManager.class)).get());
    }

    @Test
    public void startPipelineManagerMessageConsumptionDisabledTest() throws Exception {
        when(pipelineManagerRegistry.messageConsumptionEnabled()).thenReturn(false);
        Completable[] completables = new Completable[5];
        for (int i = 0; i < 5; i++) {
            completables[i] = powerMockTlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName());
        }

        Completable.mergeArray(completables).blockingAwait();

        verify(powerMockTlMessagePipelineManager, times(5)).start(any(MPFContextReqsCarrier.class),
                anyString());
        verify(mockPipeline, never()).pollSqsOnce();
        assertTrue(powerMockTlMessagePipelineManager.isPausedForStartup());
        verifyPrivate(powerMockTlMessagePipelineManager, never())
                .invoke("startAndStoreMessagePipeline", any());
        verifyPrivate(powerMockTlMessagePipelineManager, times(1))
                .invoke("getMessagePipelineConfigs", any());
    }

    @Test
    public void startPipelineManagerNoConfigTest() {
        when(mpfConfigRetriever.getConfigForAppMessageInfo(anyString()))
                .thenReturn(Maybe.empty());
        tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName())
                .test()
                .awaitCount(1)
                .assertNoErrors();

        assertFalse(tlMessagePipelineManager.hasMessagePipelines());
        verify(mpfConfigRetriever, atLeastOnce()).getConfigForAppMessageInfo(anyString());
        verify(vertx, times(1)).setTimer(eq(CONFIG_CHECK_INTERVAL_MS), any());
    }

    /**
     * Verify that we retry defining SQS queues on startup
     */
    @Test
    public void startPipelineManagerSqsFailureRecoveryTest() {
        String errorMessage = "Error defining SQS queues";
        doReturn(Completable.error(new RuntimeException(errorMessage)),
                Completable.complete())
                .when(mpfSqsClient).defineSqsQueues(anyList());
        tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName())
                .test()
                .awaitCount(1)
                .assertComplete();

        assertTrue(tlMessagePipelineManager.hasMessagePipelines());
        verify(mpfConfigRetriever, times(1)).getConfigForAppMessageInfo(anyString());
        verify(mpfSqsClient, times(2)).defineSqsQueues(anyList());
    }

    /**
     * Verify that we retry defining SQS queues when creating pipeline and sqs queues after startup
     */
    @Test
    public void startPipelineAfterStartupSqsFailureRecoveryTest() {
        String errorMessage = "Error defining SQS queues";
        doReturn(Completable.error(new RuntimeException(errorMessage)),
                Completable.complete())
                .when(mpfSqsClient).defineSqsQueues(anyList());
        tlMessagePipelineManager.checkAndConfigChange(APP_NAME)
                .test()
                .awaitCount(1)
                .assertComplete();

        assertTrue(tlMessagePipelineManager.hasMessagePipelines());
        verify(mpfConfigRetriever, times(1)).getConfigForAppMessageInfo(anyString());
        verify(mpfSqsClient, times(2)).defineSqsQueues(anyList());
    }

    /**
     * Verify that we retry defining SQS queues up to 5 times and then set liveness to false if still failing.
     */
    @Test
    public void startPipelineManagerSqsFailureTest() {
        TestScheduler testScheduler = new TestScheduler();
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);
        long timeToWaitForRetrySec = 30L;
        String errorMessage = "Error defining SQS queues";
        doReturn(Completable.error(new RuntimeException(errorMessage)))
                .when(mpfSqsClient).defineSqsQueues(anyList());
        TestObserver<Void> testObserver = tlMessagePipelineManager
                .start(contextReqs, moduleContext.getApplicationName())
                .test();
        testScheduler.advanceTimeBy(timeToWaitForRetrySec, TimeUnit.SECONDS);
        testObserver.awaitTerminalEvent();
        testObserver.assertError(RuntimeException.class)
                .assertErrorMessage(errorMessage);

        assertFalse(tlMessagePipelineManager.hasMessagePipelines());
        verify(mpfConfigRetriever, times(1)).getConfigForAppMessageInfo(anyString());
        verify(mpfSqsClient, times(6)).defineSqsQueues(anyList());
        assertFalse(LivenessManager.getInstance().getLivenessStatus().getIsAlive());
        RxJavaPlugins.setIoSchedulerHandler(null);

        // verify that started flag is set back to false on error
        doReturn(Completable.complete()).when(mpfSqsClient).defineSqsQueues(anyList());
        tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName())
                .test()
                .awaitCount(1)
                .assertComplete();

        assertTrue(tlMessagePipelineManager.hasMessagePipelines());
        verify(mpfConfigRetriever, times(2)).getConfigForAppMessageInfo(anyString());
        verify(mpfSqsClient, times(7)).defineSqsQueues(anyList());
    }

    /**
     * Verify that we retry defining SQS queues up to 5 times and then set liveness to false if still failing
     * when creating pipeline and SQS queues after startup.
     */
    @Test
    public void startPipelineAfterStartupSqsFailureTest() {
        TestScheduler testScheduler = new TestScheduler();
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);
        long timeToWaitForRetrySec = 30L;
        String errorMessage = "Error defining SQS queues";
        doReturn(Completable.error(new RuntimeException(errorMessage)))
                .when(mpfSqsClient).defineSqsQueues(anyList());
        TestObserver<Void> testObserver = tlMessagePipelineManager
                .checkAndConfigChange(APP_NAME)
                .test();
        testScheduler.advanceTimeBy(timeToWaitForRetrySec, TimeUnit.SECONDS);
        testObserver.awaitTerminalEvent();
        testObserver.assertError(RuntimeException.class)
                .assertErrorMessage(errorMessage);

        assertFalse(tlMessagePipelineManager.hasMessagePipelines());
        verify(mpfConfigRetriever, times(1)).getConfigForAppMessageInfo(anyString());
        verify(mpfSqsClient, times(6)).defineSqsQueues(anyList());
        assertFalse(LivenessManager.getInstance().getLivenessStatus().getIsAlive());
        RxJavaPlugins.setIoSchedulerHandler(null);
    }

    @Test
    public void startPipelineReceiveSqsMessagesTest() {
        tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName())
                .delay(10000, TimeUnit.MILLISECONDS)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(mpfConfigRetriever, atLeastOnce()).getConfigForAppMessageInfo(anyString());
        verify(tlMessagePipelineManager, times(1)).start(any(MPFContextReqsCarrier.class),
                anyString());
        assertTrue(tlMessagePipelineManager.isPausedForStartup());
        verify(mockPipeline, atLeastOnce()).pollSqsOnce();
    }

    @Test
    public void startPCPipelineNoPollSqsTest() {
        when(mpfConfigRetriever.getConfigForAppMessageInfo(anyString()))
                .thenReturn(Maybe.empty());
        tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName())
                .test()
                .awaitCount(1)
                .assertNoErrors();
        tlMessagePipelineManager.pollSqs();
        when(mpfConfigRetriever.getConfigForAppMessageInfo(anyString()))
                .thenReturn(Maybe.just(getMockAppMessageInfo()));
        tlMessagePipelineManager.checkAndConfigChange(moduleContext.getApplicationName()).test().assertComplete();
        tlMessagePipelineManager.pollSqs();
        verify(mockPipeline, times(1)).pollSqsOnce();

        when(mockPipeline.getConfig()).thenReturn(getMockMessagePipelineWithPCEnabled());
        tlMessagePipelineManager.pollSqs();
        verify(mockPipeline, times(1)).pollSqsOnce();

        when(mockPipeline.getConfig()).thenReturn(getMockMessagePipeline().withIsParallelConsumerEnabled(true));
        tlMessagePipelineManager.pollSqs();
        verify(mockPipeline, times(2)).pollSqsOnce();
    }

    @Test
    public void startPipelineNoSqsConfigTest() {
        when(mockPipeline.getConfig()).thenReturn(new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withMessagePipelineName("Pipeline-one"));
        tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName())
                .delay(10000, TimeUnit.MILLISECONDS)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(mpfConfigRetriever, atLeastOnce()).getConfigForAppMessageInfo(anyString());
        verify(tlMessagePipelineManager, times(1)).start(any(MPFContextReqsCarrier.class),
                anyString());
        assertTrue(tlMessagePipelineManager.isPausedForStartup());
    }

    @Test
    public void pauseResumeForStartupTest() {
        tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName()).blockingAwait();
        assertTrue(tlMessagePipelineManager.isPausedForStartup());
        tlMessagePipelineManager.resumePipelinesAfterDeployment().test().awaitCount(1).assertNoErrors();
        assertFalse(tlMessagePipelineManager.isPausedForStartup());
        tlMessagePipelineManager.pausePipelinesForDeployment().test().awaitCount(1).assertNoErrors();
        assertFalse(tlMessagePipelineManager.isPausedForStartup());
    }
    @Test
    public void pauseResumeForStartupSqsTest() {
        tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName()).blockingAwait();
        assertTrue(tlMessagePipelineManager.isPausedForStartup());
        tlMessagePipelineManager.resumePipelinesAfterDeployment().test().awaitCount(1).assertNoErrors();
        assertFalse(tlMessagePipelineManager.isPausedForStartup());
        assertTrue(tlMessagePipelineManager.isPausedForSqsProcessing());
        tlMessagePipelineManager.resumeKafkaPollingIfNeeded().blockingAwait();
        assertFalse(tlMessagePipelineManager.isPausedForSqsProcessing());
    }

    @Test
    public void pauseResumeForStartupSqsNoMessageHandlersTest() {
        assertTrue(tlMessagePipelineManager.isPausedForStartup());
        // The main purpose of the test is no null pointer in the following call (resumePipelinesAfterStartUp())
        tlMessagePipelineManager.resumePipelinesAfterDeployment().test().awaitCount(1).assertNoErrors();
        assertFalse(tlMessagePipelineManager.isPausedForStartup());
        assertTrue(tlMessagePipelineManager.isPausedForSqsProcessing());
        tlMessagePipelineManager.resumeKafkaPollingIfNeeded().test().awaitCount(1).assertNoErrors();
        assertFalse(tlMessagePipelineManager.isPausedForSqsProcessing());
    }

    @Test
    public void pauseResumeForDeploymentTest() {
        ActionFetchAppMessageInfoAppMessageInfoTypeDef newAppMsgInfo = getMockAppMessageInfo();
        newAppMsgInfo.getMessagePipelineList().get(0).setMessagePipelineName("new-pipeline");
        when(mpfConfigRetriever.getConfigForAppMessageInfo(anyString()))
                .thenReturn(Maybe.just(MPFBaseUtil.getMockAppMessageInfo()))
                .thenReturn(Maybe.just(newAppMsgInfo));

        tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName()).test().awaitCount(1).assertNoErrors();
        tlMessagePipelineManager.resumePipelinesAfterDeployment().test().awaitCount(1).assertNoErrors();
        verify(mockPipeline, never()).pauseAllConsumers(any());
        verify(mockPipeline, times(1)).resumeAllConsumers(TLMessagePipeline.PauseType.DEPLOYMENT);

        tlMessagePipelineManager.markModuleContextAsStale(true);
        assertTrue(tlMessagePipelineManager.isModuleContextStale());
        ModuleContext newModuleContext = ModuleContext.builder().withModuleName("MPFTestBaseHelper").build();
        tlMessagePipelineManager.updateModuleContextAndLogger(newModuleContext);
        verify(mpfSqsClient, atLeastOnce()).handleUpdateModuleContext(eq(newModuleContext));
        assertFalse(tlMessagePipelineManager.isModuleContextStale());

        tlMessagePipelineManager.pausePipelinesForDeployment()
                .mergeWith(tlMessagePipelineManager.checkAndConfigChange("app"))
                .test().awaitCount(1).assertNoErrors();

        verify(mockPipeline, times(1)).pauseAllConsumers(TLMessagePipeline.PauseType.DEPLOYMENT);
        verify(mockPipeline2, times(1)).pauseAllConsumers(TLMessagePipeline.PauseType.DEPLOYMENT);
        verify(mockPipeline2, never()).clearPauseType(TLMessagePipeline.PauseType.DEPLOYMENT);
    }

    @Test
    public void pauseResumeForDeploymentAppAlreadyStartedTest() {
        ActionFetchAppMessageInfoAppMessageInfoTypeDef newAppMsgInfo = getMockAppMessageInfo();
        newAppMsgInfo.getMessagePipelineList().get(0).setMessagePipelineName("new-pipeline");
        when(mpfConfigRetriever.getConfigForAppMessageInfo(anyString()))
                .thenReturn(Maybe.just(MPFBaseUtil.getMockAppMessageInfo()))
                .thenReturn(Maybe.just(newAppMsgInfo));

        tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName()).blockingAwait();
        verify(mockPipeline, never()).pauseAllConsumers(any());
        tlMessagePipelineManager.pausePipelinesForDeployment()
                .mergeWith(tlMessagePipelineManager.checkAndConfigChange("app"))
                .blockingAwait();

        verify(mockPipeline, times(1)).pauseAllConsumers(TLMessagePipeline.PauseType.DEPLOYMENT);
        verify(mockPipeline2, times(1)).pauseAllConsumers(TLMessagePipeline.PauseType.DEPLOYMENT);
        verify(mockPipeline, times(1)).shutdown();

        tlMessagePipelineManager.resumePipelinesAfterDeployment()
                .test().assertNoErrors();

        verify(mockPipeline2, times(1)).resumeAllConsumers(eq(TLMessagePipeline.PauseType.DEPLOYMENT));
    }

    @Test
    public void pauseResumeForDeploymentAppNotStartedTest() {
        ActionFetchAppMessageInfoAppMessageInfoTypeDef newAppMsgInfo = getMockAppMessageInfo();
        newAppMsgInfo.getMessagePipelineList().get(0).setMessagePipelineName("new-pipeline");
        when(mpfConfigRetriever.getConfigForAppMessageInfo(anyString()))
                .thenReturn(Maybe.just(MPFBaseUtil.getMockAppMessageInfo()))
                .thenReturn(Maybe.just(newAppMsgInfo));

        tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName()).blockingAwait();
        verify(mockPipeline, never()).pauseAllConsumers(any());
        tlMessagePipelineManager.pausePipelinesForDeployment()
                .mergeWith(tlMessagePipelineManager.checkAndConfigChange("app"))
                .blockingAwait();

        verify(mockPipeline, times(1)).pauseAllConsumers(TLMessagePipeline.PauseType.DEPLOYMENT);
        verify(mockPipeline2, times(1)).pauseAllConsumers(TLMessagePipeline.PauseType.DEPLOYMENT);

        verify(mockPipeline, times(1)).shutdown();
        verify(mockPipeline, never()).resumeAllConsumers(TLMessagePipeline.PauseType.DEPLOYMENT);
    }

    @Test
    public void stopPipelineManagerTest() throws Exception {
        powerMockTlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName()).blockingAwait();
        powerMockTlMessagePipelineManager.createParallelSqsConsumerIfNeeded();
        powerMockTlMessagePipelineManager.createSqsPartitionQueueManagerIfNeeded();
        verifyPrivate(powerMockTlMessagePipelineManager, times(1))
                .invoke("startAndStoreMessagePipeline", any());
        verifyPrivate(powerMockTlMessagePipelineManager, never())
                .invoke("startAndStoreMessagePipelineAfterStartup", any());
        powerMockTlMessagePipelineManager.stop().test().awaitTerminalEvent(5, TimeUnit.SECONDS);
        verifyPrivate(powerMockTlMessagePipelineManager, times(1))
                .invoke("shutdownAndDeleteMessagePipeline", any());
        verify(vertx, never()).cancelTimer(anyLong());
        verify(parallelSqsConsumer, never()).stop();
        verify(sqsPartitionQueueManager, never()).stop();
    }

    @Test
    public void stopAndCancelTimersPipelineManagerTest() throws Exception {
        powerMockTlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName()).blockingAwait();
        powerMockTlMessagePipelineManager.stopAndCancelTimers().test().awaitCount(1).assertNoErrors();
        verifyPrivate(powerMockTlMessagePipelineManager, times(1))
                .invoke("shutdownAndDeleteMessagePipeline", any());
        verify(vertx, times(2)).cancelTimer(anyLong());
        verify(powerMockTlMessagePipelineManager).stop();
    }

    @Test
    public void stopAndCancelTimersPipelineManagerPCEnabledTest() throws Exception {
        powerMockTlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName()).blockingAwait();
        powerMockTlMessagePipelineManager.createParallelSqsConsumerIfNeeded();
        powerMockTlMessagePipelineManager.createSqsPartitionQueueManagerIfNeeded();
        powerMockTlMessagePipelineManager.stopAndCancelTimers().test().awaitCount(1).assertNoErrors();
        verifyPrivate(powerMockTlMessagePipelineManager, times(1))
                .invoke("shutdownAndDeleteMessagePipeline", any());
        verify(vertx, times(2)).cancelTimer(anyLong());
        verify(powerMockTlMessagePipelineManager).stop();
        verify(parallelSqsConsumer).stop();
        verify(sqsPartitionQueueManager).stop();
    }

    @Test
    public void testIsPodShuttingDown() {
        mockStatic(TLLauncher.class);
        when(TLLauncher.isShutdownInProgress()).thenReturn(false);
        mockStatic(LivenessManager.class);
        LivenessManager livenessManager = mock(LivenessManager.class);
        when(LivenessManager.getInstance()).thenReturn(livenessManager);
        LivenessStatus livenessStatus = mock(LivenessStatus.class);
        when(livenessStatus.getIsAlive()).thenReturn(true);
        when(livenessManager.getLivenessStatus()).thenReturn(livenessStatus);

        assertFalse(isPodShuttingDown());
        when(TLLauncher.isShutdownInProgress()).thenReturn(true);
        assertTrue(isPodShuttingDown());
        when(livenessStatus.getIsAlive()).thenReturn(false);
        assertTrue(isPodShuttingDown());
        when(TLLauncher.isShutdownInProgress()).thenReturn(false);
        assertTrue(isPodShuttingDown());
    }

    @Test
    public void checkAndConfigChangeTest() {
        ActionFetchAppMessageInfoAppMessageInfoTypeDef emptyAppMsgInfo = getMockAppMessageInfo();
        emptyAppMsgInfo.setMessagePipelineList(Collections.emptyList());
        int updatedNumberOfConsumers = NUMBER_OF_CONSUMERS - 1;

        when(mpfConfigRetriever.getConfigForAppMessageInfo(anyString()))
                .thenReturn(Maybe.just(MPFBaseUtil.getMockAppMessageInfo()))
                .thenReturn(Maybe.just(MPFBaseUtil.getMockAppMessageInfo().withMessagePipelineList(
                        List.of(MPFBaseUtil.getMockMessagePipeline().withNumberOfConsumers(updatedNumberOfConsumers)
                                .withMpfSqsConfiguration(null)))))
                .thenReturn(Maybe.just(emptyAppMsgInfo));

        assertFalse(tlMessagePipelineManager.hasMessagePipelines());
        tlMessagePipelineManager.checkAndConfigChange("app").blockingAwait();
        MpfSqsConfigurationTypeDefinition mpfSqsConfig = Whitebox.getInternalState(TLMessagePipelineManager.class,
                "mpfSqsConfig");
        assertEquals(3, mpfSqsConfig.getMpfSqsResumeAfterEmptyPolls().intValue());
        assertTrue(tlMessagePipelineManager.hasMessagePipelines());
        verify(mockPipeline, times(1)).start();
        verify(mpfSqsClient, times(1)).defineSqsQueues(List.of(mockPipeline.getConfig()));
        tlMessagePipelineManager.checkAndConfigChange("app").blockingAwait();
        mpfSqsConfig = Whitebox.getInternalState(TLMessagePipelineManager.class,
                "mpfSqsConfig");
        assertEquals(5, mpfSqsConfig.getMpfSqsResumeAfterEmptyPolls().intValue());
        assertTrue(tlMessagePipelineManager.hasMessagePipelines());
        verify(mockPipeline2, times(1)).start();
        verify(mockPipeline, times(1)).shutdown();
        verify(mpfSqsClient, times(1)).defineSqsQueues(List.of(mockPipeline2.getConfig()));
        tlMessagePipelineManager.checkAndConfigChange("app").blockingAwait();
        assertFalse(tlMessagePipelineManager.hasMessagePipelines());
    }

    @Test
    public void checkAndConfigChangeLongCloseTest() {
        TestScheduler testScheduler = new TestScheduler();
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);
        ActionFetchAppMessageInfoAppMessageInfoTypeDef emptyAppMsgInfo = getMockAppMessageInfo();
        emptyAppMsgInfo.setMessagePipelineList(Collections.emptyList());

        when(mockPipeline2.getName()).thenReturn("Pipeline-one");
        when(mockPipeline2.getConfig()).thenReturn(new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withMessagePipelineName("Pipeline-one").withIsParallelConsumerEnabled(false));

        when(mpfConfigRetriever.getConfigForAppMessageInfo(anyString()))
                .thenReturn(Maybe.just(getMockAppMessageInfo()))
                .thenReturn(Maybe.just(getMockAppMessageInfo().withMessagePipelineList(
                        List.of(mockPipeline2.getConfig()))));

        tlMessagePipelineManager.start(contextReqs, APP_NAME)
                .test()
                .awaitCount(1)
                .assertResult();

        long timeToShutdown = 35000L;

        when(mockPipeline.shutdown())
                .thenReturn(Completable.complete()
                        .delay(timeToShutdown, TimeUnit.MILLISECONDS, Schedulers.io()))
                .thenReturn(Completable.complete());

        when(mockPipeline2.start())
                .thenReturn(Completable.error(new Exception("Intentional error.")))
                .thenReturn(Completable.complete());

        verify(mockPipeline, times(1)).start();
        verify(mpfSqsClient, times(1)).defineSqsQueues(List.of(getMockAppMessageInfo().getMessagePipelineList().get(0)));
        verify(vertx, times(1)).setTimer(eq(CONFIG_CHECK_INTERVAL_MS), any());

        TestObserver<Void> testObserver = tlMessagePipelineManager.checkAndConfigChange(APP_NAME).test();
        verify(mockPipeline, times(1)).shutdown();
        testObserver.assertNotComplete();
        verify(vertx, times(1)).setTimer(eq(CONFIG_CHECK_INTERVAL_MS), any());

        testScheduler.advanceTimeBy(timeToShutdown, TimeUnit.MILLISECONDS);
        verify(mockPipeline, times(1)).shutdown();
        testObserver.assertComplete();
        verify(vertx, times(2)).setTimer(eq(CONFIG_CHECK_INTERVAL_MS), any());

        tlMessagePipelineManager.checkAndConfigChange(APP_NAME).test().awaitTerminalEvent();
        verify(mockPipeline2, times(0)).shutdown();
        verify(mockPipeline2, times(1)).start();
        verify(mockPipeline, times(1)).shutdown();
        verify(mpfSqsClient, times(1)).defineSqsQueues(List.of(mockPipeline2.getConfig()));
        verify(vertx, times(3)).setTimer(eq(CONFIG_CHECK_INTERVAL_MS), any());

        tlMessagePipelineManager.checkAndConfigChange(APP_NAME).test().awaitTerminalEvent();
        verify(mockPipeline2, times(0)).shutdown();
        verify(mockPipeline2, times(2)).start();
        verify(mockPipeline, times(1)).shutdown();
        verify(mpfSqsClient, times(2)).defineSqsQueues(List.of(mockPipeline2.getConfig()));
        verify(vertx, times(4)).setTimer(eq(CONFIG_CHECK_INTERVAL_MS), any());

        RxJavaPlugins.setIoSchedulerHandler(null);
    }

    /**
     * Verify that checkAndConfigChange() does nothing if message processing is globally disabled.
     */
    @Test
    public void checkAndConfigChange_MessageConsumptionDisabled() throws Exception {
        when(pipelineManagerRegistry.messageConsumptionEnabled()).thenReturn(false);
        tlMessagePipelineManager.checkAndConfigChange("app").blockingAwait();
        verifyPrivate(powerMockTlMessagePipelineManager, never()).invoke("getMessagePipelineConfigs", any());
        verify(mpfSqsClient, never()).defineSqsQueues(anyList());
    }

    /**
     * Verify that checkAndConfigChange() does nothing if module context is marked as stale.
     */
    @Test
    public void checkAndConfigChange_StaleModuleContext() throws Exception {
        when(tlMessagePipelineManager.isModuleContextStale()).thenReturn(true);
        tlMessagePipelineManager.checkAndConfigChange("app").blockingAwait();
        verifyPrivate(powerMockTlMessagePipelineManager, never()).invoke("getMessagePipelineConfigs", any());
        verify(mpfSqsClient, never()).defineSqsQueues(anyList());
    }

    @Test
    public void checkAndConfigChange_DeploymentError() throws Exception {
        when(pipelineManagerRegistry.messageConsumptionEnabled()).thenReturn(true);
        when(tlMessagePipelineManager.isModuleContextStale()).thenReturn(false);
        DefaultMetricRegistry metricRegistry = mock(DefaultMetricRegistry.class);
        when(DefaultMetricRegistry.instance(eq(moduleContext))).thenReturn(metricRegistry);
        Counter shutdownCounter = mock(Counter.class);
        when(metricRegistry.counter(eq(TLMessagePipelineManager.class), eq(CONSUMER_DEPLOYMENT_ERROR_SHUTDOWN_COUNTER),
                ArgumentMatchers.<Pair<String, String>>any())).thenReturn(shutdownCounter);
        tlMessagePipelineManager.setDeploymentErrorShutdown();
        tlMessagePipelineManager.checkAndConfigChange("app").blockingAwait();
        verifyPrivate(powerMockTlMessagePipelineManager, never()).invoke("getMessagePipelineConfigs", any());
        verify(mpfSqsClient, never()).defineSqsQueues(anyList());
        verify(metricRegistry).counter(eq(TLMessagePipelineManager.class), eq(CONSUMER_DEPLOYMENT_ERROR_SHUTDOWN_COUNTER),
                ArgumentMatchers.<Pair<String, String>>any());
        verify(shutdownCounter).increment();
    }

    @Test
    public void pauseForSqsProcessingTest() {
        tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName()).blockingAwait();
        tlMessagePipelineManager.pausePipelinesForSqsProcessing().test().assertNoErrors();
        verify(mockPipeline, times(1)).pauseAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
    }

    @Test
    public void pauseForSqsProcessingErrorTest() {
        when(mockPipeline.pauseAllConsumers(any(TLMessagePipeline.PauseType.class)))
                .thenReturn(Completable.error(new IllegalStateException("Partition was revoked")));
        tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName()).blockingAwait();
        tlMessagePipelineManager.pausePipelinesForSqsProcessing().test()
                .assertError(IllegalStateException.class);
        verify(mockPipeline, times(1)).pauseAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
        assertTrue(tlMessagePipelineManager.isPausedForSqsProcessing());
    }

    @Test
    public void pauseForSqsProcessingConfigChangeTest() {
        tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName()).delay(10, TimeUnit.SECONDS).blockingAwait();
        tlMessagePipelineManager.pollSqs();
        tlMessagePipelineManager.checkAndConfigChange(moduleContext.getApplicationName()).blockingAwait();
        verify(mockPipeline2, atLeastOnce()).clearPauseType(TLMessagePipeline.PauseType.SQS_POLL);
    }

    @Test
    public void resumeKafkaPollingIfNeededTest() {
        tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName()).blockingAwait();

        AtomicInteger emptyPollCount = Whitebox.getInternalState(tlMessagePipelineManager,
                "consecutiveEmptyPollResponses");
        assertEquals(0, emptyPollCount.get());

        tlMessagePipelineManager.pausePipelinesForSqsProcessing().test().assertNoErrors();
        tlMessagePipelineManager.resumeKafkaPollingIfNeeded().test().assertNoErrors();
        verify(mockPipeline, never()).resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
        assertEquals(1, emptyPollCount.get());

        tlMessagePipelineManager.resumeKafkaPollingIfNeeded().test().assertNoErrors();
        verify(mockPipeline, never()).resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
        assertEquals(2, emptyPollCount.get());

        tlMessagePipelineManager.resumeKafkaPollingIfNeeded().test().assertNoErrors();
        verify(mockPipeline, times(1)).resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
        assertEquals(0, emptyPollCount.get());
    }

    @Test
    public void resumeKafkaPollingAfterNonEmptyPollTest() {
        tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName()).blockingAwait();

        AtomicInteger emptyPollCount = Whitebox.getInternalState(tlMessagePipelineManager,
                "consecutiveEmptyPollResponses");
        assertEquals(0, emptyPollCount.get());

        tlMessagePipelineManager.pausePipelinesForSqsProcessing().test().assertNoErrors();
        tlMessagePipelineManager.pollSqsAndResume(mockPipeline).test().awaitCount(1).assertResult();
        verify(mockPipeline, never()).resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
        assertEquals(1, emptyPollCount.get());

        when(mockPipeline.pollSqsOnce())
                .thenReturn(Single.just(List.of(1)))
                .thenReturn(Single.just(List.of(0)));

        tlMessagePipelineManager.pollSqsAndResume(mockPipeline).test().awaitCount(1).assertResult();
        verify(mockPipeline, never()).resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
        assertEquals(0, emptyPollCount.get());

        tlMessagePipelineManager.pollSqsAndResume(mockPipeline).test().awaitCount(1).assertResult();
        verify(mockPipeline, never()).resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
        assertEquals(1, emptyPollCount.get());

        tlMessagePipelineManager.pollSqsAndResume(mockPipeline).test().awaitCount(1).assertResult();
        verify(mockPipeline, never()).resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
        assertEquals(2, emptyPollCount.get());

        tlMessagePipelineManager.pollSqsAndResume(mockPipeline).test().awaitCount(1).assertResult();
        verify(mockPipeline, times(1)).resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
        assertEquals(0, emptyPollCount.get());
    }

    @Test
    public void resumeKafkaPollingFailureAfterNonEmptyPollTest() {
        tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName()).blockingAwait();

        AtomicInteger emptyPollCount = Whitebox.getInternalState(tlMessagePipelineManager,
                "consecutiveEmptyPollResponses");
        AtomicBoolean sqsInProgress = Whitebox.getInternalState(tlMessagePipelineManager,
                "sqsBackoffInProgress");
        assertEquals(0, emptyPollCount.get());

        tlMessagePipelineManager.pausePipelinesForSqsProcessing().test().assertNoErrors();
        tlMessagePipelineManager.pollSqsAndResume(mockPipeline).test().awaitCount(1).assertResult();
        verify(mockPipeline, never()).resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
        assertEquals(1, emptyPollCount.get());
        assertTrue(sqsInProgress.get());

        when(mockPipeline.pollSqsOnce())
                .thenReturn(Single.just(List.of(1)))
                .thenReturn(Single.just(List.of(0)));

        when(mockPipeline.resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL)))
                .thenReturn(Completable.error(new MPFException("Error Resuming consumers")))
                .thenReturn(Completable.complete());

        tlMessagePipelineManager.pollSqsAndResume(mockPipeline).test().awaitCount(1).assertResult();
        verify(mockPipeline, never()).resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
        assertEquals(0, emptyPollCount.get());
        assertTrue(sqsInProgress.get());

        tlMessagePipelineManager.pollSqsAndResume(mockPipeline).test().awaitCount(1).assertResult();
        verify(mockPipeline, never()).resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
        assertEquals(1, emptyPollCount.get());
        assertTrue(sqsInProgress.get());

        tlMessagePipelineManager.pollSqsAndResume(mockPipeline).test().awaitCount(1).assertResult();
        verify(mockPipeline, never()).resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
        assertEquals(2, emptyPollCount.get());
        assertTrue(sqsInProgress.get());

        tlMessagePipelineManager.pollSqsAndResume(mockPipeline).test().awaitCount(1).assertResult();
        verify(mockPipeline, times(1)).resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
        assertEquals(3, emptyPollCount.get());
        assertTrue(sqsInProgress.get());

        tlMessagePipelineManager.pollSqsAndResume(mockPipeline).test().awaitCount(1).assertResult();
        verify(mockPipeline, times(2)).resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
        assertEquals(0, emptyPollCount.get());
        assertFalse(sqsInProgress.get());
    }

    @Test
    public void resumeKafkaPollingPausedInBetween() {
        doReturn(Completable.complete()).when(mpfSqsClient).sendMessageBatchToSqs(anyList(), anyBoolean());
        doReturn(Completable.complete()).when(mpfSqsClient).changeMessageVisibilityBatch(anyList());
        when(mockPipeline.resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL)))
                .thenAnswer(invocationOnMock -> tlMessagePipelineManager.handleSqsRateLimitError(List.of()));

        tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName()).blockingAwait();

        AtomicInteger emptyPollCount = Whitebox.getInternalState(tlMessagePipelineManager,
                "consecutiveEmptyPollResponses");
        AtomicBoolean sqsInProgress = Whitebox.getInternalState(tlMessagePipelineManager,
                "sqsBackoffInProgress");

        assertEquals(0, emptyPollCount.get());
        tlMessagePipelineManager.pausePipelinesForSqsProcessing().test().assertNoErrors();

        tlMessagePipelineManager.pollSqsAndResume(mockPipeline).repeat(2).test().awaitCount(1).assertResult();
        verify(mockPipeline, never()).resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
        assertEquals(2, emptyPollCount.get());
        assertTrue(sqsInProgress.get());

        tlMessagePipelineManager.pollSqsAndResume(mockPipeline).test().awaitCount(1).assertResult();
        verify(mockPipeline, times(1)).resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
        assertEquals(0, emptyPollCount.get());
        assertTrue(sqsInProgress.get());
    }

    @Test
    public void pollImmediatelyAfterMaxPollTest() {
        tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName()).blockingAwait();
        when(mockPipeline.pollSqsOnce())
                .thenReturn(Single.just(List.of(MAX_SQS_POLL, MAX_SQS_POLL)))
                .thenReturn(Single.just(List.of(MAX_SQS_POLL, MAX_SQS_POLL)))
                .thenReturn(Single.just(List.of(MAX_SQS_POLL, MAX_SQS_POLL - 1)));

        tlMessagePipelineManager.pausePipelinesForSqsProcessing().test().assertNoErrors();
        tlMessagePipelineManager.pollSqsAndResume(mockPipeline).test().awaitCount(1).assertResult();
        verify(mockPipeline, times(3)).pollSqsOnce();
    }

    @Test
    public void resumeKafkaPollingIfNeededDefaultSqsConfigTest() throws Exception {
        mockPipeline = mock(TLMessagePipeline.class);
        when(mockPipeline.start()).thenReturn(Completable.complete());
        when(mockPipeline.shutdown()).thenReturn(Completable.complete());
        when(mockPipeline.pollSqs()).thenReturn(Single.just(Collections.emptyList()));
        when(mockPipeline.pollSqsOnce()).thenReturn(Single.just(Collections.emptyList()));
        when(mockPipeline.getName()).thenReturn("Pipeline-one");
        ActionFetchAppMessageInfoMessagePipelineTypeDef config = mock(ActionFetchAppMessageInfoMessagePipelineTypeDef.class);
        when(config.getMpfSqsConfiguration()).thenReturn(null);
        when(mpfConfigRetriever.getConfigForAppMessageInfo(anyString()))
                .thenReturn(Maybe.just(MPFBaseUtil.getMockAppMessageInfoNoSqs()));
        when(mockPipeline.getConfig()).thenReturn(config);
        when(mockPipeline.resumeAllConsumers(any())).thenReturn(Completable.complete());
        when(mockPipeline.pauseAllConsumers(any())).thenReturn(Completable.complete());
        PowerMockito.whenNew(TLMessagePipeline.class).withAnyArguments().thenReturn(mockPipeline);

        tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName()).blockingAwait();

        AtomicInteger emptyPollCount = Whitebox.getInternalState(tlMessagePipelineManager,
                "consecutiveEmptyPollResponses");
        assertEquals(0, emptyPollCount.get());

        tlMessagePipelineManager.pausePipelinesForSqsProcessing().test().assertNoErrors();
        tlMessagePipelineManager.resumeKafkaPollingIfNeeded().test().assertNoErrors();
        verify(mockPipeline, never()).resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
        assertEquals(1, emptyPollCount.get());

        tlMessagePipelineManager.resumeKafkaPollingIfNeeded().test().assertNoErrors();
        verify(mockPipeline, never()).resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
        assertEquals(2, emptyPollCount.get());

        tlMessagePipelineManager.resumeKafkaPollingIfNeeded().test().assertNoErrors();
        verify(mockPipeline, never()).resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
        assertEquals(3, emptyPollCount.get());

        tlMessagePipelineManager.resumeKafkaPollingIfNeeded().test().assertNoErrors();
        verify(mockPipeline, never()).resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
        assertEquals(4, emptyPollCount.get());

        tlMessagePipelineManager.resumeKafkaPollingIfNeeded().test().assertNoErrors();
        verify(mockPipeline, times(1)).resumeAllConsumers(eq(TLMessagePipeline.PauseType.SQS_POLL));
        assertEquals(0, emptyPollCount.get());
    }

    @Test
    public void testHandleSqsRateLimitError() {
        when(mpfSqsClient.sendMessageBatchToSqs(anyList(), anyBoolean())).thenReturn(Completable.complete());
        when(mpfSqsClient.changeMessageVisibilityBatch(anyList())).thenReturn(Completable.complete());

        tlMessagePipelineManager.start(contextReqs, moduleContext.getApplicationName()).test().assertComplete();
        tlMessagePipelineManager.createParallelSqsConsumerIfNeeded();
        KafkaConsumerRecord<String, String> kafkaRecordForSqs = getConsumerRecord(TOPIC, 0, 10L,
                false, true);
        tlMessagePipelineManager.handleSqsRateLimitError(List.of(kafkaRecordForSqs)).test().assertComplete();
        verify(parallelSqsConsumer, times(1)).onMessageSentToSqs();
        verify(mockPipeline, times(1)).pauseAllConsumers(TLMessagePipeline.PauseType.SQS_POLL);
        verify(mpfSqsClient, times(1)).sendMessageBatchToSqs(List.of(kafkaRecordForSqs), false);
        verify(mpfSqsClient, times(1)).changeMessageVisibilityBatch(List.of());

        KafkaConsumerRecord<String, String> sqsRecordForSqs = getConsumerRecord(TOPIC, 0, 10L,
                true, true);
        tlMessagePipelineManager.handleSqsRateLimitError(List.of(sqsRecordForSqs)).test().assertComplete();
        verify(parallelSqsConsumer, times(2)).onMessageSentToSqs();
        verify(mockPipeline, times(2)).pauseAllConsumers(TLMessagePipeline.PauseType.SQS_POLL);
        verify(mpfSqsClient, times(1)).sendMessageBatchToSqs(List.of(kafkaRecordForSqs), false);
        verify(mpfSqsClient, times(1)).changeMessageVisibilityBatch(List.of(sqsRecordForSqs));

        tlMessagePipelineManager.handleSqsRateLimitError(List.of(kafkaRecordForSqs, sqsRecordForSqs)).test().assertComplete();
        verify(parallelSqsConsumer, times(3)).onMessageSentToSqs();
        verify(mockPipeline, times(3)).pauseAllConsumers(TLMessagePipeline.PauseType.SQS_POLL);
        verify(mpfSqsClient, times(2)).sendMessageBatchToSqs(List.of(kafkaRecordForSqs), false);
        verify(mpfSqsClient, times(2)).changeMessageVisibilityBatch(List.of(sqsRecordForSqs));

        tlMessagePipelineManager.handleSqsRateLimitError(List.of(kafkaRecordForSqs, kafkaRecordForSqs)).test().assertComplete();
        verify(parallelSqsConsumer, times(4)).onMessageSentToSqs();
        verify(mockPipeline, times(4)).pauseAllConsumers(TLMessagePipeline.PauseType.SQS_POLL);
        verify(mpfSqsClient, times(1)).sendMessageBatchToSqs(List.of(kafkaRecordForSqs, kafkaRecordForSqs), false);
        verify(mpfSqsClient, times(2)).changeMessageVisibilityBatch(List.of(sqsRecordForSqs));

        when(mpfSqsClient.sendMessageBatchToSqs(anyList(), anyBoolean()))
                .thenReturn(Completable.error(new RuntimeException("Error connecting to SQS")));
        tlMessagePipelineManager.handleSqsRateLimitError(List.of(kafkaRecordForSqs)).test().assertError(RuntimeException.class);
        verify(parallelSqsConsumer, times(5)).onMessageSentToSqs();
        verify(mockPipeline, times(5)).pauseAllConsumers(TLMessagePipeline.PauseType.SQS_POLL);

        when(mpfSqsClient.sendMessageBatchToSqs(anyList(), anyBoolean()))
                .thenReturn(Completable.complete());
        when(mpfSqsClient.changeMessageVisibilityBatch(anyList()))
                .thenReturn(Completable.error(new RuntimeException("Error connecting to SQS")));
        tlMessagePipelineManager.handleSqsRateLimitError(List.of(kafkaRecordForSqs)).test().assertComplete();
        verify(parallelSqsConsumer, times(6)).onMessageSentToSqs();
        verify(mockPipeline, times(6)).pauseAllConsumers(TLMessagePipeline.PauseType.SQS_POLL);
    }

    @Test
    public void testCreateSqsPcComponents() {
        try {
            whenNew(ParallelSqsConsumer.class).withAnyArguments()
                    .thenReturn(parallelSqsConsumer, mock(ParallelSqsConsumer.class));
            whenNew(SqsPartitionQueueManager.class).withAnyArguments()
                    .thenReturn(sqsPartitionQueueManager, mock(SqsPartitionQueueManager.class));
        } catch (Exception e) {
            fail("Failed to mock SQS PC components: " + e.getMessage());
        }
        assertNull(tlMessagePipelineManager.getSqsPartitionQueueManager());
        assertNull(tlMessagePipelineManager.getParallelSqsConsumer());

        assertEquals(parallelSqsConsumer, tlMessagePipelineManager.createParallelSqsConsumerIfNeeded());
        assertEquals(parallelSqsConsumer, tlMessagePipelineManager.createParallelSqsConsumerIfNeeded());
        assertEquals(parallelSqsConsumer, tlMessagePipelineManager.getParallelSqsConsumer());

        assertEquals(sqsPartitionQueueManager, tlMessagePipelineManager.createSqsPartitionQueueManagerIfNeeded());
        assertEquals(sqsPartitionQueueManager, tlMessagePipelineManager.createSqsPartitionQueueManagerIfNeeded());
        assertEquals(sqsPartitionQueueManager, tlMessagePipelineManager.getSqsPartitionQueueManager());
    }

    @Test
    public void testUpdatesAllowPrometheusFallbackWhenApplicationTypeChanges() throws Exception {
        when(mpfConfigRetriever.getConfigForAppMessageInfo(anyString()))
                .thenReturn(Maybe.just(getMockAppMessageInfo()));

        powerMockTlMessagePipelineManager.checkAndConfigChange(moduleContext.getApplicationName()).test().assertComplete();

        PowerMockito.verifyPrivate(powerMockTlMessagePipelineManager).invoke("updateAllowPrometheusFallback");

        List<TLMessagePipeline> pipelinesList = powerMockTlMessagePipelineManager.getMessagePipelines();
        for (TLMessagePipeline pipeline : pipelinesList) {
            verify(pipeline).updateAllowPrometheusFallback();
        }
    }
}