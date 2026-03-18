/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.consume;

import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLDeciderMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLFactMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv12.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv12.MpfConfigurationSettingTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoAppMessageInfoTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ApplicationManagerFetchAppMessageInfoResponseV6;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.MpfSqsConfigurationTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.ActionFetchMessageTopicMessageTopicTypeDef;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupManager;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.authzclient.TestVaultKeyLoaderProvider;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.circuitbreaker.CircuitBreakerProxy;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreakerType;
import com.tracelink.dnp.sdk.circuitbreaker.TLToggleCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.monitor.CircuitBreakerTransitionMonitor;
import com.tracelink.dnp.sdk.circuitbreaker.monitor.ResourceCircuitBreakerMonitor;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ModuleCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.config.KernelConfigMonitor;
import com.tracelink.dnp.sdk.context.ApplicationContext;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpDeciderProcessorRxV2;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.module.ModuleStartupMonitor;
import com.tracelink.dnp.sdk.mpf.controller.MPFController;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.ParallelKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.ParallelSqsConsumer;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.PartitionQueueManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.ProcessingManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.RebalanceNotifier;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.SqsPartitionQueueManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.offsetmanagement.OffsetManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.SimpleWorkQueueManager;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.SizeBasedWorkQueueManager;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.sqs.MPFSqsClient;
import com.tracelink.dnp.sdk.pubsub.SdkTopics;
import com.tracelink.dnp.sdk.pubsub.messages.CircuitBreakerTransitionMessage;
import com.tracelink.dnp.sdk.utils.ApplicationCollection;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.github.resilience4j.circuitbreaker.CircuitBreaker;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.lang3.tuple.Pair;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.reflect.Whitebox;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.BATCH_CONSUMER_MAX_CONCURRENT_MESSAGES_KEY;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.BATCH_CONSUMER_MAX_POLL_RECORDS_KEY;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.DEFAULT_MAX_WAIT_CYCLES;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.MESSAGE_ID_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.RECEIPT_HANDLE_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.RECEIVE_COUNT_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.SIZE_BASED_CLASSIFICATION;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.SQS_PROCESSING_EXCEPTION_ENCOUNTERED_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager.DEFAULT_MPF_SQS_CONFIGURATION;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumerTest.getMockKafkaConsumerRecord;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.BATCH_MAX_SIZE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONSUMER_MAX_POLL_RECORDS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DEAD_LETTER_QUEUE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.LICENSE_PLATE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_DEFAULT_DECIDER_NOTATION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_DELIMITER;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_TEST_TOPIC;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_TEST_TOPIC2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.TOPIC;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockKafkaConsumerRecords;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockMessagePipeline;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockMessagePipelineWithPCEnabled;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.SEPARATE_CONSUMERS_PER_TOPIC;
import static junit.framework.TestCase.assertEquals;
import static junit.framework.TestCase.assertTrue;
import static org.bouncycastle.asn1.ASN1Boolean.TRUE;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeast;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.verifyStatic;
import static org.powermock.api.mockito.PowerMockito.whenNew;

/**
 * Test class for TLMessagePipeline.
 * <p>
 * Create 13Sep2021
 *
 * @author jpowell
 */
@RunWith(PowerMockRunner.class)
@PrepareForTest({ClassLoader.class, PrefixLookupManager.class, JsonSchemaManager.class, MPFKafkaConsumer.class,
        TLMessagePipeline.class, VertxUtils.class, CircuitBreakerProxy.class, PropertiesUtils.class})
public class TLMessagePipelineTest extends MPFTestBaseHelper {

    private static final String PREFIX = "prefix";

    private ModuleContext moduleContext;
    private ContextLogger contextLogger;
    private MPFKafkaConsumer mpfKafkaConsumer;
    private int numberOfConsumers;
    private TLMessagePipeline spiedMessagePipeline;
    private CircuitBreakerTransitionMonitor healthCheckMonitor;
    private TLMessagePipelineManager pipelineManager;
    private MPFSqsClient mpfSqsClient;
    // Parallel consumer components
    private SqsPartitionQueueManager sqsPartitionQueueManager;
    private ParallelSqsConsumer parallelSqsConsumer;
    private PartitionQueueManager partitionQueueManager;
    private ParallelKafkaConsumer parallelKafkaConsumer;
    private SimpleWorkQueueManager workQueueManager;
    private SimpleWorkQueueManager sqsWorkQueueManager;
    private ProcessingManager processingManager;
    private OffsetManager offsetManager;

    @TLMessageHandler(
            messageType = "app1:decider-message-type:v1",
            messageService = "app1:decider-message-service:v1"
    )
    public static class TLDeciderTest implements TLDeciderMessageHandlerRxV2<SingleMessage<HelloRequest>> {

        @Override
        public Single<TLDeciderReturnV2> processMessage(DnpContextRx dnpContextRx,
                                                        SingleMessage<HelloRequest> helloRequestSingleMessage) {
            return null;
        }
    }

    public static class DeciderTestProcessorV2 extends DnpDeciderProcessorRxV2 {

        String name;

        /**
         * The constructor method for DnpDeciderProcessorRx
         *
         * @param builder - DnpMessageProcessorBuilder
         */
        public DeciderTestProcessorV2(DnpMessageProcessorV2Builder builder, String name) {
            super(builder);
            this.name = name;
        }

        @Override
        protected <T extends TLObject> Single<TLDeciderReturnV2> handleMessage(MPFIntermediateMessageV2 intermediateMessage,
                                                                               T payload) {
            System.out.println("DeciderTestProcessor.handleMessage.");
            TLFactMessageV2 factMessage = new TLFactMessageV2();
            factMessage.setMessageType(FACT_MESSAGE_TYPE);
            factMessage.setPayload(new HelloResponse());

            TLDeciderReturnV2 deciderMessage = new TLDeciderReturnV2();
            deciderMessage.withFact(factMessage);

            TLRequestMessageV2 requestMessageV2 = new TLRequestMessageV2()
                    .withMessageService(DECIDER_MESSAGE_SERVICE)
                    .withMessageType(DECIDER_MESSAGE_TYPE)
                    .withPayload(new HelloResponse());
            return Single.just(deciderMessage.withRequest(requestMessageV2));
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public String getFQN() {
            return name;
        }
    }

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + TLMessagePipelineTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + TLMessagePipelineTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {

        init();

        Vertx vertx = VERTX;

        ClassLoader classLoader = mock(ClassLoader.class);
        Class clazz = ApplicationManagerFetchAppMessageInfoResponseV6.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);

        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());

        var kernelConfig = new KernelConfigurationSettingsTypeDefinition()
                .withMpfConfigurationSetting(new MpfConfigurationSettingTypeDefinition());
        KernelConfigMonitor.notify(kernelConfig);

        moduleContext = ModuleContext.builder(config).withModuleClassLoader(classLoader).build();
        moduleContext.getConfigMap().put("bypassHealthCheckPause", false);

        JsonObject moduleConfig = JsonObject.of(moduleContext.getConfigMap());

        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.complete());

        VertxUtils vertxUtils = mock(VertxUtils.class);
        mockStatic(VertxUtils.class);
        when(VertxUtils.getInstance()).thenReturn(vertxUtils);
        when(VertxUtils.getInstance().getVertx()).thenReturn(java.util.Optional.ofNullable(vertx));

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));

        VerticleMessenger messenger = new VerticleMessenger(VERTX, moduleContext, contextLogger);
        healthCheckMonitor = spy(new CircuitBreakerTransitionMonitor());
        Mockito.when(healthCheckMonitor.isNoneOpen()).thenReturn(true);

        ApplicationContext applicationContext = ApplicationCollection.get(moduleContext);
        Whitebox.setInternalState(applicationContext, "healthCheckMonitor", healthCheckMonitor, ApplicationContext.class);

        ResourceCircuitBreakerMonitor.getInstance().init();

        TLDeciderTest handler = new TLDeciderTest();
        DnpMessageProcessorV2Builder messageProcessorBuilder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(handler)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(LICENSE_PLATE)
                        .withScanRecord(createScanRecord(handler));
        DnpBaseDeciderProcessorV2 dnpBaseDeciderProcessor1 =
                new DeciderTestProcessorV2(messageProcessorBuilder,
                        PREFIX + DECIDER_MESSAGE_SERVICE + MPF_DELIMITER + DECIDER_MESSAGE_TYPE);
        DnpBaseDeciderProcessorV2 dnpBaseDeciderProcessor2 =
                new DeciderTestProcessorV2(messageProcessorBuilder,
                        PREFIX + DECIDER_MESSAGE_SERVICE + MPF_DEFAULT_DECIDER_NOTATION);

        TLMessageHandlerRegistry handlerRegistry = new TLMessageHandlerRegistry();
        handlerRegistry.getDeciderHandlers().addDeciderHandler(dnpBaseDeciderProcessor1);
        handlerRegistry.getDeciderHandlers().addDeciderHandler(dnpBaseDeciderProcessor2);
        handlerRegistry.getDeciderHandlers().addDeciderMessageService(DECIDER_MESSAGE_SERVICE, DECIDER_MESSAGE_TYPE);

        PrefixLookupManager prefixLookupManager = mock(PrefixLookupManager.class);
        when(prefixLookupManager.getMsgHandlerPrefix(anyString(), anyString(), anyString(),
                anyString(), any(), anyBoolean())).thenReturn(
                Single.just(Pair.of("ownerId", PREFIX)));

        MPFContextReqsCarrier contextReqs = new MPFContextReqsCarrier(TestVaultKeyLoaderProvider.DEFAULT_KEY_LOADER, prefixLookupManager,
                mock(PolicyVerifier.class), null);

        mpfKafkaConsumer = mock(MPFKafkaConsumer.class);
        when(mpfKafkaConsumer.startPoll(anyBoolean())).thenReturn(Completable.complete());
        when(mpfKafkaConsumer.stopPoll()).thenReturn(Completable.complete());
        when(mpfKafkaConsumer.pauseMessageConsumption()).thenReturn(Completable.complete());
        when(mpfKafkaConsumer.resumeMessageConsumption()).thenReturn(Completable.complete());
        when(mpfKafkaConsumer.isMessageConsumptionPaused()).thenReturn(Single.just(false));
        when(mpfKafkaConsumer.processSqsMessages(anyList())).thenReturn(Single.just(List.of()));

        mockStatic(CircuitBreakerProxy.class);
        when(CircuitBreakerProxy.newProxyInstance(any(), any(), anyString())).thenReturn(mpfKafkaConsumer);

        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getMockMessagePipeline();
        numberOfConsumers = messagePipelineConfig.getNumberOfConsumers();

        TLToggleCircuitBreaker breaker = Mockito.mock(TLToggleCircuitBreaker.class);
        when(breaker.getState()).thenReturn(CircuitBreaker.State.CLOSED);
        ModuleCircuitBreakerRegistry registry = mock(ModuleCircuitBreakerRegistry.class);
        when(registry.getCustomCircuitBreaker(anyString(), any(), any(), anyBoolean())).thenReturn(breaker);
        ModuleStartupMonitor moduleStartupMonitor = new ModuleStartupMonitor(moduleContext, registry);

        ModuleCollection.addItems(moduleContext, messenger, moduleStartupMonitor);

        pipelineManager = spy(new TLMessagePipelineManager(moduleContext, vertx, handlerRegistry));
        pipelineManager.setContextReqs(contextReqs);
        pipelineManager.setTLContext(mock(TLContext.class));
        when(pipelineManager.getApplicationType())
                .thenReturn(ActionFetchAppMessageInfoAppMessageInfoTypeDef.ApplicationType.ENTERPRISE);

        mpfSqsClient = mock(MPFSqsClient.class);
        when(mpfSqsClient.receiveAndDecodeMessagesFromSqs(anyInt(), anyInt())).thenReturn(Single.just(List.of()));
        when(mpfSqsClient.getSqsQueueUrl()).thenReturn("sqsQueueUrl");
        Whitebox.setInternalState(pipelineManager, "mpfSqsClient", mpfSqsClient);
        when(pipelineManager.getMpfSqsClient()).thenReturn(mpfSqsClient);

        sqsPartitionQueueManager = mock(SqsPartitionQueueManager.class);
        doNothing().when(sqsPartitionQueueManager).init(any(ActionFetchAppMessageInfoMessagePipelineTypeDef.class));
        when(pipelineManager.getSqsPartitionQueueManager()).thenReturn(sqsPartitionQueueManager);
        doReturn(sqsPartitionQueueManager).when(pipelineManager).createSqsPartitionQueueManagerIfNeeded();
        parallelSqsConsumer = mock(ParallelSqsConsumer.class);
        doNothing().when(parallelSqsConsumer).start(any(TLMessagePipeline.class));
        when(pipelineManager.getParallelSqsConsumer()).thenReturn(parallelSqsConsumer);
        doReturn(parallelSqsConsumer).when(pipelineManager).createParallelSqsConsumerIfNeeded();

        mockParallelConsumerComponents();

        spiedMessagePipeline = spy(new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient));
        spiedMessagePipeline.clearDeploymentPause();
    }

    @After
    public void afterEach() {
        ModuleCollection.removeAll(moduleContext);
    }

    @Test
    public void testInvalidPipelineAppConfigTest() {
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getMockMessagePipeline();
        pipelineManager.getModuleContext().getConfigMap().put(BATCH_CONSUMER_MAX_POLL_RECORDS_KEY, 0);
        try {
            new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
            Assert.fail();
        } catch (IllegalStateException e) {
            assertEquals(BATCH_CONSUMER_MAX_POLL_RECORDS_KEY + " was given as 0, but must be greater than 0", e.getMessage());
        }
        pipelineManager.getModuleContext().getConfigMap().put(BATCH_CONSUMER_MAX_CONCURRENT_MESSAGES_KEY, 0);
        try {
            new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
            Assert.fail();
        } catch (IllegalStateException e) {
            assertEquals(BATCH_CONSUMER_MAX_CONCURRENT_MESSAGES_KEY + " was given as 0, but must be greater than 0", e.getMessage());
        }
        messagePipelineConfig.setIsBatchProcessingEnabled(false);
        try {
            new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
        } catch (IllegalStateException e) {
            Assert.fail();
        }
    }

    @Test
    public void testInvalidPipelineConfigTest() {
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getMockMessagePipeline();
        try {
            new TLMessagePipeline(pipelineManager, messagePipelineConfig
                    .withBatchConsumerMaxPollRecords(0), DEAD_LETTER_QUEUE, mpfSqsClient);
            Assert.fail();
        } catch (IllegalStateException e) {
            assertEquals(BATCH_CONSUMER_MAX_POLL_RECORDS_KEY + " was given as 0, but must be greater than 0", e.getMessage());
        }
        try {
            new TLMessagePipeline(pipelineManager, messagePipelineConfig
                    .withBatchConsumerMaxConcurrentMessages(0), DEAD_LETTER_QUEUE, mpfSqsClient);
            Assert.fail();
        } catch (IllegalStateException e) {
            assertEquals(BATCH_CONSUMER_MAX_CONCURRENT_MESSAGES_KEY + " was given as 0, but must be greater than 0", e.getMessage());
        }
        messagePipelineConfig.setIsBatchProcessingEnabled(false);
        try {
            new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
        } catch (IllegalStateException e) {
            Assert.fail();
        }
    }

    @Test
    public void testGetMaxNumberSqsMessages() {
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getMockMessagePipeline();
        pipelineManager.getModuleContext().getConfigMap().put(BATCH_CONSUMER_MAX_CONCURRENT_MESSAGES_KEY, 7);
        TLMessagePipeline pipeline = new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
        assertEquals(7, pipeline.getMaxNumberSqsMessages());
        messagePipelineConfig.setBatchConsumerMaxConcurrentMessages(3);
        pipeline = new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
        assertEquals(3, pipeline.getMaxNumberSqsMessages());

        messagePipelineConfig.setIsBatchProcessingEnabled(false);
        pipeline = new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
        assertEquals(10, pipeline.getMaxNumberSqsMessages());
        messagePipelineConfig.setConsumerMaxPollRecords(5);
        pipeline = new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
        assertEquals(5, pipeline.getMaxNumberSqsMessages());

        messagePipelineConfig.setIsParallelConsumerEnabled(true);
        pipeline = new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
        assertEquals(5, pipeline.getMaxNumberSqsMessages());
        messagePipelineConfig.setParallelConsumer(new ParallelConsumer());
        pipeline = new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
        when(sqsPartitionQueueManager.getMaxQueueSize()).thenReturn(7);
        assertEquals(3, pipeline.getMaxNumberSqsMessages());
        when(sqsPartitionQueueManager.getMaxQueueSize()).thenReturn(0);
        assertEquals(1, pipeline.getMaxNumberSqsMessages());
    }

    @Test
    public void testCanConsumeMessagesFromSqs() {
        spiedMessagePipeline = spy(new TLMessagePipeline(pipelineManager, getMockMessagePipeline(), DEAD_LETTER_QUEUE, mpfSqsClient));
        assertFalse(spiedMessagePipeline.canConsumeMessagesFromSqs());
        spiedMessagePipeline.clearDeploymentPause();
        assertTrue(spiedMessagePipeline.canConsumeMessagesFromSqs());
        spiedMessagePipeline.pauseAllConsumers(TLMessagePipeline.PauseType.DEPLOYMENT).test().assertComplete();
        assertFalse(spiedMessagePipeline.canConsumeMessagesFromSqs());
        spiedMessagePipeline.pauseAllConsumers(TLMessagePipeline.PauseType.HEALTH_CHECK).test().assertComplete();
        assertFalse(spiedMessagePipeline.canConsumeMessagesFromSqs());
        spiedMessagePipeline.pauseAllConsumers(TLMessagePipeline.PauseType.SQS_POLL).test().assertComplete();
        assertFalse(spiedMessagePipeline.canConsumeMessagesFromSqs());
        spiedMessagePipeline.resumeAllConsumers(TLMessagePipeline.PauseType.DEPLOYMENT).test().assertComplete();
        assertFalse(spiedMessagePipeline.canConsumeMessagesFromSqs());
        spiedMessagePipeline.resumeAllConsumers(TLMessagePipeline.PauseType.HEALTH_CHECK).test().assertComplete();
        assertTrue(spiedMessagePipeline.canConsumeMessagesFromSqs());
        spiedMessagePipeline.resumeAllConsumers(TLMessagePipeline.PauseType.SQS_POLL).test().assertComplete();
        assertTrue(spiedMessagePipeline.canConsumeMessagesFromSqs());
        spiedMessagePipeline.pauseAllConsumers(TLMessagePipeline.PauseType.HEALTH_CHECK).test().assertComplete();
        assertFalse(spiedMessagePipeline.canConsumeMessagesFromSqs());
    }

    @Test
    public void testGetSqsConfig() {
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getMockMessagePipeline();
        MpfSqsConfigurationTypeDefinition nonPcSqsConfig = messagePipelineConfig.getMpfSqsConfiguration();
        MpfSqsConfigurationTypeDefinition pcSqsConfig = new MpfSqsConfigurationTypeDefinition()
                .withMpfSqsInitialDelayInSeconds(1)
                .withMpfSqsRetries(1)
                .withMpfSqsResumeAfterEmptyPolls(7);
        TLMessagePipeline pipeline = new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
        assertEquals(nonPcSqsConfig, pipeline.getSqsConfig());
        messagePipelineConfig.setIsParallelConsumerEnabled(null);
        pipeline = new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
        assertEquals(nonPcSqsConfig, pipeline.getSqsConfig());
        messagePipelineConfig.setIsParallelConsumerEnabled(true);
        pipeline = new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
        assertEquals(nonPcSqsConfig, pipeline.getSqsConfig());
        messagePipelineConfig.setMpfSqsConfiguration(null);
        pipeline = new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
        assertEquals(DEFAULT_MPF_SQS_CONFIGURATION, pipeline.getSqsConfig());
        messagePipelineConfig.setParallelConsumer(new ParallelConsumer());
        pipeline = new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
        assertEquals(DEFAULT_MPF_SQS_CONFIGURATION, pipeline.getSqsConfig());
        messagePipelineConfig.setParallelConsumer(new ParallelConsumer().withMpfSqsConfiguration(pcSqsConfig));
        pipeline = new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
        assertEquals(pcSqsConfig, pipeline.getSqsConfig());
    }

    @Test
    public void testOnPartitionsSeenInSqs() {
        mockParallelConsumerComponents();
        io.vertx.kafka.client.common.TopicPartition topicPartition =
                new io.vertx.kafka.client.common.TopicPartition(TOPIC, PARTITION);
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getMockMessagePipeline();
        TLMessagePipeline pipeline = new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
        pipeline.onPartitionsSeenInSqs(topicPartition);
        pipeline.start().test().awaitCount(1).assertNoErrors();
        verify(sqsWorkQueueManager, never()).assignPartitions(anySet());

        messagePipelineConfig = getMockMessagePipelineWithPCEnabled();
        pipeline = new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
        pipeline.onPartitionsSeenInSqs(topicPartition);
        verify(sqsWorkQueueManager, never()).assignPartitions(anySet());

        pipeline.start().test().awaitCount(1).assertNoErrors();
        pipeline.onPartitionsSeenInSqs(topicPartition);
        verify(sqsWorkQueueManager).assignPartitions(eq(Set.of(topicPartition)));
    }

    @Test
    public void testGetMaxWaitCycles() {
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getMockMessagePipeline();
        TLMessagePipeline pipeline = new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
        assertEquals(DEFAULT_MAX_WAIT_CYCLES, pipeline.getMaxWaitCycles());
        pipelineManager.getModuleContext().getKernelConfiguration().getMpfConfigurationSetting().setMaxWaitCycles(3);
        assertEquals(3, pipeline.getMaxWaitCycles());
        pipeline.getConfig().setParallelConsumer(new ParallelConsumer().withMaxWaitCycles(5));
        assertEquals(3, pipeline.getMaxWaitCycles());
        pipeline.getConfig().setIsParallelConsumerEnabled(true);
        assertEquals(5, pipeline.getMaxWaitCycles());
        pipeline.getConfig().setParallelConsumer(new ParallelConsumer());
        assertEquals(DEFAULT_MAX_WAIT_CYCLES, pipeline.getMaxWaitCycles());
        pipeline.getConfig().setParallelConsumer(null);
        assertEquals(DEFAULT_MAX_WAIT_CYCLES, pipeline.getMaxWaitCycles());
    }

    @Test
    public void testStartPipeline() {
        mockStatic(MPFKafkaConsumer.class);
        when(MPFKafkaConsumer.createConsumer(any(TLMessagePipeline.class), any(MPFKafkaConfig.class),
                any(MPFController.class), anyInt())).thenReturn(mpfKafkaConsumer);

        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getMockMessagePipeline();
        assertPipelineConfig(messagePipelineConfig, CONSUMER_MAX_POLL_RECORDS, CONSUMER_MAX_POLL_RECORDS * BATCH_MAX_SIZE);

        pipelineManager.getModuleContext().getConfigMap().put(BATCH_CONSUMER_MAX_CONCURRENT_MESSAGES_KEY, 3);
        assertPipelineConfig(messagePipelineConfig, 3, 3 * BATCH_MAX_SIZE);

        pipelineManager.getModuleContext().getConfigMap().put(BATCH_CONSUMER_MAX_POLL_RECORDS_KEY, 50);
        assertPipelineConfig(messagePipelineConfig, 3, 50);

        messagePipelineConfig.setBatchConsumerMaxPollRecords(70);
        assertPipelineConfig(messagePipelineConfig, 3, 70);

        messagePipelineConfig.setBatchConsumerMaxConcurrentMessages(7);
        messagePipelineConfig.setNumberOfConsumers(4);
        assertPipelineConfig(messagePipelineConfig, 7, 70);

        verify(parallelSqsConsumer, never()).start(any(TLMessagePipeline.class));
        verify(sqsPartitionQueueManager, never()).init(any(ActionFetchAppMessageInfoMessagePipelineTypeDef.class));
    }

    @Test
    public void testStartPipelineParallelConsumer() {
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getMockMessagePipelineWithPCEnabled();

        TLMessagePipeline pipeline = new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
        pipeline.start().test().awaitCount(1).assertNoErrors();

        verify(parallelKafkaConsumer).init();
        verify(parallelSqsConsumer).start(eq(pipeline));
        verify(offsetManager).init();
        verify(sqsPartitionQueueManager).init(eq(messagePipelineConfig));
        verify(processingManager, never()).shutdown();
        verify(workQueueManager, never()).clearQueues();
        verify(sqsWorkQueueManager, never()).clearQueues();
        verify(partitionQueueManager, never()).clearQueues();
        verify(offsetManager, never()).shutdown();
        verify(parallelKafkaConsumer, never()).stopPoll();
        assertTrue(Whitebox.getInternalState(pipeline, "controller", TLMessagePipeline.class) instanceof MPFController);

        pipeline.shutdown()
                .test()
                .awaitCount(1)
                .assertNoErrors();
        verify(processingManager).shutdown();
        verify(workQueueManager).clearQueues();
        verify(sqsWorkQueueManager).clearQueues();
        verify(partitionQueueManager).clearQueues();
        verify(offsetManager).shutdown();
        verify(parallelKafkaConsumer).stopPoll();
        verify(sqsPartitionQueueManager, never()).stop();
        verify(parallelSqsConsumer).stop();
        verify(sqsPartitionQueueManager).onPipelineShutdown();
    }

    @Test
    public void testUpdateAllowPrometheusFallback() throws Exception {
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getMockMessagePipeline();

        MPFController controller = mock(MPFController.class);
        whenNew(MPFController.class).withAnyArguments().thenReturn(controller);

        TLMessagePipeline pipeline = new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);

        Completable.fromAction(pipeline::updateAllowPrometheusFallback)
                .test()
                .assertComplete()
                .assertNoErrors();
        verify(controller, never()).updateAllowPrometheusFallback();

        pipeline.start().test().awaitCount(1).assertNoErrors();
        Completable.fromAction(pipeline::updateAllowPrometheusFallback)
                .test()
                .assertComplete()
                .assertNoErrors();
        verify(controller).updateAllowPrometheusFallback();
    }

    @Test
    public void testStartPipelineSizeBasedParallelConsumer() {
        SizeBasedWorkQueueManager workQueueManager = mock(SizeBasedWorkQueueManager.class);
        SizeBasedWorkQueueManager sqsWorkQueueManager = mock(SizeBasedWorkQueueManager.class);

        try {
            whenNew(SizeBasedWorkQueueManager.class)
                    .withArguments(eq(partitionQueueManager), anyMap(), any(ParallelConsumer.class),
                            any(DefaultMetricRegistry.class), any(Vertx.class), any(ContextLogger.class))
                    .thenReturn(workQueueManager);
            whenNew(SizeBasedWorkQueueManager.class)
                    .withArguments(eq(sqsPartitionQueueManager), anyMap(), any(ParallelConsumer.class),
                            any(DefaultMetricRegistry.class), any(Vertx.class), any(ContextLogger.class))
                    .thenReturn(sqsWorkQueueManager);
            RebalanceNotifier rebalanceNotifier = mock(RebalanceNotifier.class);
            whenNew(RebalanceNotifier.class)
                    .withArguments(eq(partitionQueueManager), eq(workQueueManager), eq(processingManager), eq(offsetManager),
                            eq(parallelKafkaConsumer))
                    .thenReturn(rebalanceNotifier);
        } catch (Exception e) {
            fail("Failed to mock sized based work queue manager: " + e.getMessage());
        }

        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getMockMessagePipelineWithPCEnabled();
        messagePipelineConfig.getParallelConsumer().setClassificationType(SIZE_BASED_CLASSIFICATION);
        messagePipelineConfig.getParallelConsumer().setProcessorClassJson("[]");

        TLMessagePipeline pipeline = new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
        pipeline.start().test().awaitCount(1).assertNoErrors();

        verify(parallelKafkaConsumer).init();
        verify(parallelSqsConsumer).start(eq(pipeline));
        verify(offsetManager).init();
        verify(sqsPartitionQueueManager).init(eq(messagePipelineConfig));
        verify(processingManager, never()).shutdown();
        verify(workQueueManager, never()).clearQueues();
        verify(sqsWorkQueueManager, never()).clearQueues();
        verify(partitionQueueManager, never()).clearQueues();
        verify(offsetManager, never()).shutdown();
        verify(parallelKafkaConsumer, never()).stopPoll();

        pipeline.shutdown()
                .test()
                .awaitCount(1)
                .assertNoErrors();
        verify(processingManager).shutdown();
        verify(workQueueManager).clearQueues();
        verify(sqsWorkQueueManager).clearQueues();
        verify(partitionQueueManager).clearQueues();
        verify(offsetManager).shutdown();
        verify(parallelKafkaConsumer).stopPoll();
        verify(sqsPartitionQueueManager, never()).stop();
        verify(parallelSqsConsumer).stop();
        verify(sqsPartitionQueueManager).onPipelineShutdown();
    }

    /**
     * Mock parallel consumer components that would be created if pipeline started with parallel consumer was enabled.
     */
    private void mockParallelConsumerComponents() {
        try {
            partitionQueueManager = mock(PartitionQueueManager.class);

            whenNew(PartitionQueueManager.class).withAnyArguments()
                    .thenReturn(partitionQueueManager);
            workQueueManager = mock(SimpleWorkQueueManager.class);
            sqsWorkQueueManager = mock(SimpleWorkQueueManager.class);
            whenNew(SimpleWorkQueueManager.class)
                    .withArguments(eq(partitionQueueManager), anyInt(), any(ParallelConsumer.class),
                            any(DefaultMetricRegistry.class), any(Vertx.class), any(ContextLogger.class))
                    .thenReturn(workQueueManager);
            whenNew(SimpleWorkQueueManager.class)
                    .withArguments(eq(sqsPartitionQueueManager), anyInt(), any(ParallelConsumer.class),
                            any(DefaultMetricRegistry.class), any(Vertx.class), any(ContextLogger.class))
                    .thenReturn(sqsWorkQueueManager);
            offsetManager = mock(OffsetManager.class);
            when(offsetManager.shutdown()).thenReturn(Completable.complete());
            whenNew(OffsetManager.class)
                    .withAnyArguments()
                    .thenReturn(offsetManager);
            processingManager = mock(ProcessingManager.class);
            whenNew(ProcessingManager.class)
                    .withAnyArguments()
                    .thenReturn(processingManager);
            parallelKafkaConsumer = mock(ParallelKafkaConsumer.class);
            when(parallelKafkaConsumer.stopPoll()).thenReturn(Completable.complete());
            when(parallelKafkaConsumer.init()).thenReturn(Completable.complete());
            when(parallelKafkaConsumer.pauseMessageConsumption()).thenReturn(Completable.complete());
            when(parallelKafkaConsumer.resumeMessageConsumption()).thenReturn(Completable.complete());
            whenNew(ParallelKafkaConsumer.class)
                    .withAnyArguments()
                    .thenReturn(parallelKafkaConsumer);
            RebalanceNotifier rebalanceNotifier = mock(RebalanceNotifier.class);
            whenNew(RebalanceNotifier.class)
                    .withArguments(eq(partitionQueueManager), eq(workQueueManager), eq(processingManager), eq(offsetManager),
                            eq(parallelKafkaConsumer))
                    .thenReturn(rebalanceNotifier);
        } catch (Exception e) {
            fail("Failed to mock parallel consumer components");
        }
    }

    @Test
    public void testStartPipelinePcEnabledButNoConfig() {
        mockStatic(MPFKafkaConsumer.class);
        when(MPFKafkaConsumer.createConsumer(any(TLMessagePipeline.class), any(MPFKafkaConfig.class),
                any(MPFController.class), anyInt())).thenReturn(mpfKafkaConsumer);

        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getMockMessagePipeline();
        messagePipelineConfig.setIsParallelConsumerEnabled(true);
        messagePipelineConfig.setParallelConsumer(null);

        assertPipelineConfig(messagePipelineConfig, CONSUMER_MAX_POLL_RECORDS, CONSUMER_MAX_POLL_RECORDS * BATCH_MAX_SIZE);
    }

    @Test
    public void testStartPipelineSeparateConsumerConfig() {
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getMockMessagePipeline();
        messagePipelineConfig.getAdditionalProperties().put(SEPARATE_CONSUMERS_PER_TOPIC, true);
        messagePipelineConfig.getTopicsToPoll().add(MPF_TEST_TOPIC2);

        ActionFetchMessageTopicMessageTopicTypeDef mpfTestTopicTypeDef = new ActionFetchMessageTopicMessageTopicTypeDef();
        mpfTestTopicTypeDef.setNumberPartitions(3);
        mpfTestTopicTypeDef.setMessageTopicFqn(MPF_TEST_TOPIC);
        PowerMockito.when(mpfConfigRetriever.getConfigForMessageTopic(MPF_TEST_TOPIC))
                .thenReturn(Single.just(mpfTestTopicTypeDef));

        ActionFetchMessageTopicMessageTopicTypeDef mpfTestTopicTypeDef2 = new ActionFetchMessageTopicMessageTopicTypeDef();
        mpfTestTopicTypeDef2.setNumberPartitions(3);
        mpfTestTopicTypeDef2.setMessageTopicFqn(MPF_TEST_TOPIC2);
        PowerMockito.when(mpfConfigRetriever.getConfigForMessageTopic(MPF_TEST_TOPIC2))
                .thenReturn(Single.just(mpfTestTopicTypeDef2));

        mockStatic(MPFKafkaConsumer.class);
        when(MPFKafkaConsumer.createConsumer(any(TLMessagePipeline.class), any(MPFKafkaConfig.class),
                any(MPFController.class), anyInt(), anyString())).thenReturn(mpfKafkaConsumer);

        assertPipelineConfigSeparateConsumerConfig(messagePipelineConfig, CONSUMER_MAX_POLL_RECORDS,
                CONSUMER_MAX_POLL_RECORDS * BATCH_MAX_SIZE, 4);

        pipelineManager.getModuleContext().getConfigMap().put(BATCH_CONSUMER_MAX_CONCURRENT_MESSAGES_KEY, 3);
        assertPipelineConfigSeparateConsumerConfig(messagePipelineConfig, 3,
                3 * BATCH_MAX_SIZE, 4);

        pipelineManager.getModuleContext().getConfigMap().put(BATCH_CONSUMER_MAX_POLL_RECORDS_KEY, 50);
        assertPipelineConfigSeparateConsumerConfig(messagePipelineConfig, 3,
                50, 4);

        messagePipelineConfig.setBatchConsumerMaxPollRecords(70);
        assertPipelineConfigSeparateConsumerConfig(messagePipelineConfig, 3,
                70, 4);

        messagePipelineConfig.setBatchConsumerMaxConcurrentMessages(7);
        messagePipelineConfig.setNumberOfConsumers(4);
        numberOfConsumers = messagePipelineConfig.getNumberOfConsumers();
        assertPipelineConfigSeparateConsumerConfig(messagePipelineConfig, 7, 70, 6);
    }

    @Test
    public void testStartPipelineSeparateConsumerConfigNull() {
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getMockMessagePipeline();
        messagePipelineConfig.getAdditionalProperties().put(SEPARATE_CONSUMERS_PER_TOPIC, null);

        ActionFetchMessageTopicMessageTopicTypeDef mpfTestTopicTypeDef = new ActionFetchMessageTopicMessageTopicTypeDef();
        mpfTestTopicTypeDef.setNumberPartitions(3);
        mpfTestTopicTypeDef.setMessageTopicFqn(MPF_TEST_TOPIC);
        PowerMockito.when(mpfConfigRetriever.getConfigForMessageTopic(MPF_TEST_TOPIC))
                .thenReturn(Single.just(mpfTestTopicTypeDef));

        ActionFetchMessageTopicMessageTopicTypeDef mpfTestTopicTypeDef2 = new ActionFetchMessageTopicMessageTopicTypeDef();
        mpfTestTopicTypeDef2.setNumberPartitions(3);
        mpfTestTopicTypeDef2.setMessageTopicFqn(MPF_TEST_TOPIC2);
        PowerMockito.when(mpfConfigRetriever.getConfigForMessageTopic(MPF_TEST_TOPIC2))
                .thenReturn(Single.just(mpfTestTopicTypeDef2));

        mockStatic(MPFKafkaConsumer.class);
        when(MPFKafkaConsumer.createConsumer(any(TLMessagePipeline.class), any(MPFKafkaConfig.class),
                any(MPFController.class), anyInt())).thenReturn(mpfKafkaConsumer);

        assertPipelineConfig(messagePipelineConfig, CONSUMER_MAX_POLL_RECORDS,
                CONSUMER_MAX_POLL_RECORDS * BATCH_MAX_SIZE);

    }

    /**
     * Assert that starting the pipeline with the given config will create consumers with the expected config values.
     *
     * @param messagePipelineConfig         Config of message pipeline to start
     * @param expectedMaxConcurrentMessages Expected value for batchConsumerMaxConcurrentMessages config
     * @param expectedBatchMaxPollRecords   Expected value for batchConsumerMaxPollRecords config
     */
    private void assertPipelineConfig(ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig,
                                      int expectedMaxConcurrentMessages, int expectedBatchMaxPollRecords) {
        ArgumentCaptor<MPFKafkaConfig> configCaptor = ArgumentCaptor.forClass(MPFKafkaConfig.class);

        TLMessagePipeline pipeline = new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
        pipeline.start().test().awaitCount(1).assertResult();
        verifyStatic(MPFKafkaConsumer.class, times(messagePipelineConfig.getNumberOfConsumers()));
        MPFKafkaConsumer.createConsumer(eq(pipeline), configCaptor.capture(), any(MPFController.class), anyInt());
        MPFKafkaConfig capturedConfig = configCaptor.getValue();
        assertEquals(expectedMaxConcurrentMessages, capturedConfig.getBatchConsumerMaxConcurrentMessages());
        assertEquals(expectedBatchMaxPollRecords, capturedConfig.getBatchConsumerMaxPollRecords());
        assertTrue(Whitebox.getInternalState(pipeline, "controller", TLMessagePipeline.class) instanceof MPFController);
    }

    /**
     * Assert that starting the pipeline with the given config will create consumers with the expected config values.
     *
     * @param messagePipelineConfig         Config of message pipeline to start
     * @param expectedMaxConcurrentMessages Expected value for batchConsumerMaxConcurrentMessages config
     * @param expectedBatchMaxPollRecords   Expected value for batchConsumerMaxPollRecords config
     */
    private void assertPipelineConfigSeparateConsumerConfig(ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig,
                                      int expectedMaxConcurrentMessages, int expectedBatchMaxPollRecords, int numberOfConsumers) {
        ArgumentCaptor<MPFKafkaConfig> configCaptor = ArgumentCaptor.forClass(MPFKafkaConfig.class);

        TLMessagePipeline pipeline = new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
        pipeline.start().test().awaitCount(1).assertResult();
        verifyStatic(MPFKafkaConsumer.class, times(numberOfConsumers));
        MPFKafkaConsumer.createConsumer(eq(pipeline), configCaptor.capture(), any(MPFController.class), anyInt(), anyString());
        MPFKafkaConfig capturedConfig = configCaptor.getValue();
        assertEquals(expectedMaxConcurrentMessages, capturedConfig.getBatchConsumerMaxConcurrentMessages());
        assertEquals(expectedBatchMaxPollRecords, capturedConfig.getBatchConsumerMaxPollRecords());
    }

    @Test
    public void healthCheckSuccessTest() throws InterruptedException {
        spiedMessagePipeline.start().subscribe();

        Thread.sleep(moduleContext.getModuleHealthcheck().getMilliSecondFrequency());

        spiedMessagePipeline.shutdown().subscribe();

        Mockito.verify(healthCheckMonitor, Mockito.atLeastOnce()).isNoneOpen();
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();
        verify(mpfKafkaConsumer, never()).pauseMessageConsumption();
    }

    @Test
    public void healthCheckFailureTest() throws InterruptedException {
        Mockito.when(healthCheckMonitor.isNoneOpen()).thenReturn(false);

        spiedMessagePipeline.start().subscribe();

        Thread.sleep(moduleContext.getModuleHealthcheck().getMilliSecondFrequency());
        verify(mpfKafkaConsumer, times(numberOfConsumers)).pauseMessageConsumption();
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();

        Mockito.when(healthCheckMonitor.isNoneOpen()).thenReturn(true);
        // Ensure that at least one polling cycle occurs after health check mock is changed to healthy.
        Thread.sleep(moduleContext.getModuleHealthcheck().getMilliSecondFrequency() * 2);

        spiedMessagePipeline.shutdown().subscribe();

        verify(mpfKafkaConsumer, times(numberOfConsumers)).resumeMessageConsumption();
        verify(mpfKafkaConsumer, times(numberOfConsumers)).pauseMessageConsumption();
    }

    @Test
    public void circuitBreakerFailureTest() throws InterruptedException {
        CircuitBreakerTransitionMessage message =
                new CircuitBreakerTransitionMessage("testBreaker",
                        TLCircuitBreakerType.RESOURCE,
                        CircuitBreaker.State.CLOSED,
                        CircuitBreaker.State.OPEN);

        VerticleMessenger messenger = Try.of(() ->
                Whitebox.getInternalState(ResourceCircuitBreakerMonitor.getInstance(), VerticleMessenger.class)).get();
        messenger.publish(SdkTopics.CIRCUIT_BREAKER_TRANSITION_EVENT, message);
        Thread.sleep(1000); // Publish happens on its own thread so wait for the message to propagate

        spiedMessagePipeline.start().subscribe();

        Thread.sleep(moduleContext.getModuleHealthcheck().getMilliSecondFrequency());
        verify(mpfKafkaConsumer, times(numberOfConsumers)).pauseMessageConsumption();
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();

        message = new CircuitBreakerTransitionMessage("testBreaker",
                TLCircuitBreakerType.RESOURCE,
                CircuitBreaker.State.OPEN,
                CircuitBreaker.State.CLOSED);
        messenger.publish(SdkTopics.CIRCUIT_BREAKER_TRANSITION_EVENT, message);
        Thread.sleep(1000); // Publish happens on its own thread so wait for the message to propagate

        // Ensure that at least one polling cycle occurs after health check mock is changed to healthy.
        Thread.sleep(moduleContext.getModuleHealthcheck().getMilliSecondFrequency() * 2);

        spiedMessagePipeline.shutdown().subscribe();

        verify(mpfKafkaConsumer, times(numberOfConsumers)).resumeMessageConsumption();
        verify(mpfKafkaConsumer, times(numberOfConsumers)).pauseMessageConsumption();
    }

    @Test
    public void healthCheckFailureRetryResumeTest() throws InterruptedException {
        Mockito.when(healthCheckMonitor.isNoneOpen()).thenReturn(false);

        spiedMessagePipeline.start().subscribe();

        Thread.sleep(moduleContext.getModuleHealthcheck().getMilliSecondFrequency());
        verify(mpfKafkaConsumer, times(numberOfConsumers)).pauseMessageConsumption();
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();

        Mockito.when(healthCheckMonitor.isNoneOpen()).thenReturn(true);
        // Ensure that at least one polling cycle occurs after health check mock is changed to healthy.
        Thread.sleep(moduleContext.getModuleHealthcheck().getMilliSecondFrequency() * 2);

        verify(mpfKafkaConsumer, times(numberOfConsumers)).resumeMessageConsumption();
        verify(mpfKafkaConsumer, times(numberOfConsumers)).pauseMessageConsumption();

        // Test that it will try to resume the consumers again if they are still paused.
        when(mpfKafkaConsumer.isMessageConsumptionPaused())
                .thenReturn(Single.just(true))
                .thenReturn(Single.just(false));

        // Check that it retries only for the one instance that is still paused.
        verify(mpfKafkaConsumer, Mockito.atLeast(numberOfConsumers)).isMessageConsumptionPaused();
        Thread.sleep(moduleContext.getModuleHealthcheck().getMilliSecondFrequency() * 3);
        verify(mpfKafkaConsumer, atLeast(numberOfConsumers + 1)).resumeMessageConsumption();
        verify(mpfKafkaConsumer, times(numberOfConsumers)).pauseMessageConsumption();
        spiedMessagePipeline.shutdown().subscribe();
    }

    @Test
    public void healthCheckFailureBypassTest() throws InterruptedException {
        Mockito.when(healthCheckMonitor.isNoneOpen()).thenReturn(false);
        moduleContext.getConfigMap().put("bypassHealthCheckPause", true);

        spiedMessagePipeline.start().subscribe();

        Thread.sleep(moduleContext.getModuleHealthcheck().getMilliSecondFrequency());

        spiedMessagePipeline.shutdown().subscribe();

        Mockito.verify(healthCheckMonitor, Mockito.atLeastOnce()).isNoneOpen();
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();
        verify(mpfKafkaConsumer, never()).pauseMessageConsumption();
    }

    @Test
    public void healthCheckFailureBypassWhenPausedTest() throws InterruptedException {
        Mockito.when(healthCheckMonitor.isNoneOpen()).thenReturn(false);

        spiedMessagePipeline.start().subscribe();

        Thread.sleep(moduleContext.getModuleHealthcheck().getMilliSecondFrequency());
        verify(mpfKafkaConsumer, times(numberOfConsumers)).pauseMessageConsumption();
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();

        moduleContext.getConfigMap().put("bypassHealthCheckPause", true);
        // Ensure that at least one polling cycle occurs after bypass is enabled.
        Thread.sleep(moduleContext.getModuleHealthcheck().getMilliSecondFrequency() * 2);

        spiedMessagePipeline.shutdown().subscribe();

        Mockito.verify(healthCheckMonitor, Mockito.atLeastOnce()).isNoneOpen();
        verify(mpfKafkaConsumer, times(numberOfConsumers)).resumeMessageConsumption();
        verify(mpfKafkaConsumer, times(numberOfConsumers)).pauseMessageConsumption();
    }

    @Test
    public void pipelineStartsWithDeploymentPause() {
        spiedMessagePipeline = spy(new TLMessagePipeline(pipelineManager, getMockMessagePipeline(), DEAD_LETTER_QUEUE, mpfSqsClient));

        spiedMessagePipeline.start().subscribe();
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();
        verify(mpfKafkaConsumer, never()).pauseMessageConsumption();

        spiedMessagePipeline.pauseAllConsumers(TLMessagePipeline.PauseType.DEPLOYMENT).subscribe();
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();
        verify(mpfKafkaConsumer, times(numberOfConsumers)).pauseMessageConsumption();

        spiedMessagePipeline.resumeAllConsumers(TLMessagePipeline.PauseType.DEPLOYMENT).subscribe();
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();
        verify(mpfKafkaConsumer, times(numberOfConsumers)).pauseMessageConsumption();

        spiedMessagePipeline.resumeAllConsumers(TLMessagePipeline.PauseType.DEPLOYMENT).subscribe();
        spiedMessagePipeline.resumeAllConsumers(TLMessagePipeline.PauseType.SQS_POLL).subscribe();
        spiedMessagePipeline.shutdown().subscribe();
        verify(mpfKafkaConsumer, times(numberOfConsumers)).resumeMessageConsumption();
        verify(mpfKafkaConsumer, times(numberOfConsumers)).pauseMessageConsumption();
    }

    @Test
    public void deployPauseSuccessTest() {
        spiedMessagePipeline.start().subscribe();
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();
        verify(mpfKafkaConsumer, never()).pauseMessageConsumption();

        spiedMessagePipeline.pauseAllConsumers(TLMessagePipeline.PauseType.DEPLOYMENT).subscribe();
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();
        verify(mpfKafkaConsumer, times(numberOfConsumers)).pauseMessageConsumption();

        spiedMessagePipeline.resumeAllConsumers(TLMessagePipeline.PauseType.DEPLOYMENT).subscribe();
        spiedMessagePipeline.shutdown().subscribe();
        verify(mpfKafkaConsumer, times(numberOfConsumers)).resumeMessageConsumption();
        verify(mpfKafkaConsumer, times(numberOfConsumers)).pauseMessageConsumption();
    }

    @Test
    public void multiplePausesSuccessTest() {
        spiedMessagePipeline.start().subscribe();
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();
        verify(mpfKafkaConsumer, never()).pauseMessageConsumption();

        spiedMessagePipeline.pauseAllConsumers(TLMessagePipeline.PauseType.DEPLOYMENT).subscribe();
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();
        verify(mpfKafkaConsumer, times(numberOfConsumers)).pauseMessageConsumption();

        spiedMessagePipeline.pauseAllConsumers(TLMessagePipeline.PauseType.HEALTH_CHECK).subscribe();
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();
        verify(mpfKafkaConsumer, times(numberOfConsumers * 2)).pauseMessageConsumption();

        spiedMessagePipeline.resumeAllConsumers(TLMessagePipeline.PauseType.DEPLOYMENT).subscribe();
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();
        verify(mpfKafkaConsumer, times(numberOfConsumers * 2)).pauseMessageConsumption();

        spiedMessagePipeline.resumeAllConsumers(TLMessagePipeline.PauseType.HEALTH_CHECK).subscribe();
        spiedMessagePipeline.shutdown().subscribe();
        verify(mpfKafkaConsumer, times(numberOfConsumers)).resumeMessageConsumption();
        verify(mpfKafkaConsumer, times(numberOfConsumers * 2)).pauseMessageConsumption();

        verify(workQueueManager, never()).pauseWorkQueues();
        verify(workQueueManager, never()).resumeWorkQueues();
        verify(sqsWorkQueueManager, never()).pauseWorkQueues();
        verify(sqsWorkQueueManager, never()).resumeWorkQueues();

    }

    @Test
    public void parallelConsumerPauseResumeTest() {
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getMockMessagePipelineWithPCEnabled();
        TLMessagePipeline pipeline = new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient);
        pipeline.start().test().awaitCount(1).assertNoErrors();
        pipeline.clearDeploymentPause();

        verify(workQueueManager, never()).pauseWorkQueues();
        verify(workQueueManager, never()).resumeWorkQueues();
        verify(sqsWorkQueueManager, never()).pauseWorkQueues();
        verify(sqsWorkQueueManager, never()).resumeWorkQueues();
        verify(parallelKafkaConsumer, never()).pauseMessageConsumption();
        verify(parallelKafkaConsumer, never()).resumeMessageConsumption();

        pipeline.pauseAllConsumers(TLMessagePipeline.PauseType.DEPLOYMENT).subscribe();
        verify(workQueueManager, times(1)).pauseWorkQueues();
        verify(workQueueManager, times(0)).resumeWorkQueues();
        verify(sqsWorkQueueManager, times(1)).pauseWorkQueues();
        verify(sqsWorkQueueManager, times(0)).resumeWorkQueues();
        verify(parallelKafkaConsumer, times(1)).pauseMessageConsumption();
        verify(parallelKafkaConsumer, times(0)).resumeMessageConsumption();

        pipeline.pauseAllConsumers(TLMessagePipeline.PauseType.HEALTH_CHECK).subscribe();
        verify(workQueueManager, times(2)).pauseWorkQueues();
        verify(workQueueManager, times(0)).resumeWorkQueues();
        verify(sqsWorkQueueManager, times(2)).pauseWorkQueues();
        verify(sqsWorkQueueManager, times(0)).resumeWorkQueues();
        verify(parallelKafkaConsumer, times(2)).pauseMessageConsumption();
        verify(parallelKafkaConsumer, times(0)).resumeMessageConsumption();

        pipeline.resumeAllConsumers(TLMessagePipeline.PauseType.HEALTH_CHECK).subscribe();
        verify(workQueueManager, times(2)).pauseWorkQueues();
        verify(workQueueManager, times(0)).resumeWorkQueues();
        verify(sqsWorkQueueManager, times(2)).pauseWorkQueues();
        verify(sqsWorkQueueManager, times(0)).resumeWorkQueues();
        verify(parallelKafkaConsumer, times(2)).pauseMessageConsumption();
        verify(parallelKafkaConsumer, times(0)).resumeMessageConsumption();

        pipeline.pauseAllConsumers(TLMessagePipeline.PauseType.SQS_POLL).subscribe();
        verify(workQueueManager, times(3)).pauseWorkQueues();
        verify(workQueueManager, times(0)).resumeWorkQueues();
        verify(sqsWorkQueueManager, times(2)).pauseWorkQueues();
        verify(sqsWorkQueueManager, times(0)).resumeWorkQueues();
        verify(parallelKafkaConsumer, times(3)).pauseMessageConsumption();
        verify(parallelKafkaConsumer, times(0)).resumeMessageConsumption();

        pipeline.resumeAllConsumers(TLMessagePipeline.PauseType.DEPLOYMENT).subscribe();
        verify(workQueueManager, times(3)).pauseWorkQueues();
        verify(workQueueManager, times(0)).resumeWorkQueues();
        verify(sqsWorkQueueManager, times(2)).pauseWorkQueues();
        verify(sqsWorkQueueManager, times(1)).resumeWorkQueues();
        verify(parallelKafkaConsumer, times(3)).pauseMessageConsumption();
        verify(parallelKafkaConsumer, times(0)).resumeMessageConsumption();

        pipeline.resumeAllConsumers(TLMessagePipeline.PauseType.SQS_POLL).subscribe();
        verify(workQueueManager, times(3)).pauseWorkQueues();
        verify(workQueueManager, times(1)).resumeWorkQueues();
        verify(sqsWorkQueueManager, times(2)).pauseWorkQueues();
        verify(sqsWorkQueueManager, times(2)).resumeWorkQueues();
        verify(parallelKafkaConsumer, times(3)).pauseMessageConsumption();
        verify(parallelKafkaConsumer, times(1)).resumeMessageConsumption();
    }

    @Test
    public void healthCheckFailureNoRecoveryTest() throws InterruptedException {
        Mockito.when(healthCheckMonitor.isNoneOpen()).thenReturn(false);

        spiedMessagePipeline.start().subscribe();

        Thread.sleep(moduleContext.getModuleHealthcheck().getMilliSecondFrequency());

        spiedMessagePipeline.shutdown().subscribe();

        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();
        verify(mpfKafkaConsumer, atLeast(numberOfConsumers)).pauseMessageConsumption();
    }

    @Test
    public void throttlingOptOutsTest() {
        String mpfTestKafkaTopicName = "mpf-test.default-topic";
        assertTrue(spiedMessagePipeline.getPartitionGroupOptOutsForTopic(mpfTestKafkaTopicName).isPresent());
        assertEquals(2, spiedMessagePipeline.getPartitionGroupOptOutsForTopic(mpfTestKafkaTopicName).get().size());
        assertTrue(spiedMessagePipeline.getPartitionGroupOptOutsForTopic(mpfTestKafkaTopicName).get().containsAll(List.of("pg1", "pg2")));
        assertTrue(spiedMessagePipeline.getPartitionGroupOptOutsForTopic("NoExistingTopic").isEmpty());
    }

    @Test
    public void pollSqsNonSqsConfigTest() {
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getMockMessagePipeline().withMpfSqsConfiguration(null);
        spiedMessagePipeline = spy(new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient));
        spiedMessagePipeline.clearDeploymentPause();
        List<io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord<String, String>> records
                = getMockKafkaConsumerRecords(contextLogger);
        spiedMessagePipeline.start().test().assertNoErrors();

        when(mpfKafkaConsumer.processSqsMessages(anyList()))
                .thenReturn(Single.just(records));
        when(mpfSqsClient.deleteSqsMessages(anyList())).thenReturn(Completable.complete());
        when(mpfSqsClient.changeMessageVisibilityBatch(anyList())).thenReturn(Completable.complete());
        when(pipelineManager.resumeKafkaPollingIfNeeded()).thenReturn(Completable.complete());
        List<KafkaConsumerRecord<String, String>> receivedRecords = getMockReceiveMessageResponse();
        when(mpfSqsClient.receiveAndDecodeMessagesFromSqs(anyInt(), anyInt()))
                .thenReturn(Single.just(receivedRecords));

        spiedMessagePipeline.pollSqs().test().assertNoErrors();

        verify(mpfSqsClient, times(numberOfConsumers)).receiveAndDecodeMessagesFromSqs(anyInt(), anyInt());
        verify(mpfKafkaConsumer, times(numberOfConsumers)).processSqsMessages(anyList());
        verify(mpfSqsClient, times(2)).deleteSqsMessages(records);
        verify(mpfSqsClient, never()).changeMessageVisibilityBatch(records);
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();
        verify(mpfKafkaConsumer, never()).pauseMessageConsumption();
    }

    @Test
    public void pollSqsChangeVisibilityTest() {
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getMockMessagePipeline().withMpfSqsConfiguration(null);
        spiedMessagePipeline = spy(new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient));
        spiedMessagePipeline.clearDeploymentPause();
        List<io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord<String, String>> records
                = getMockKafkaConsumerRecords(contextLogger);
        records = records.stream().peek(record ->
                record.getDelegate().record().headers()
                        .add(SQS_PROCESSING_EXCEPTION_ENCOUNTERED_HEADER, TRUE.toString().getBytes(StandardCharsets.UTF_8)))
                .collect(Collectors.toList());
        spiedMessagePipeline.start().test().assertNoErrors();

        when(mpfKafkaConsumer.processSqsMessages(anyList()))
                .thenReturn(Single.just(records));
        when(mpfSqsClient.deleteSqsMessages(anyList())).thenReturn(Completable.complete());
        when(mpfSqsClient.changeMessageVisibilityBatch(anyList())).thenReturn(Completable.complete());
        when(pipelineManager.resumeKafkaPollingIfNeeded()).thenReturn(Completable.complete());
        List<KafkaConsumerRecord<String, String>> receivedRecords = getMockReceiveMessageResponse();
        when(mpfSqsClient.receiveAndDecodeMessagesFromSqs(anyInt(), anyInt()))
                .thenReturn(Single.just(receivedRecords));

        spiedMessagePipeline.pollSqs().test().assertNoErrors();

        verify(mpfSqsClient, times(numberOfConsumers)).receiveAndDecodeMessagesFromSqs(anyInt(), anyInt());
        verify(mpfKafkaConsumer, times(numberOfConsumers)).processSqsMessages(anyList());
        verify(mpfSqsClient, never()).deleteSqsMessages(records);
        verify(mpfSqsClient, times(2)).changeMessageVisibilityBatch(records);
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();
        verify(mpfKafkaConsumer, never()).pauseMessageConsumption();
    }

    @Test
    public void pollSqsActivePauseTest() {
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getMockMessagePipeline().withMpfSqsConfiguration(null);
        spiedMessagePipeline = spy(new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient));
        spiedMessagePipeline.start().test().assertNoErrors();

        spiedMessagePipeline.pollSqs().test().assertNoErrors().assertValue(value -> value.get(0).equals(-1));

        verify(mpfSqsClient, never()).receiveAndDecodeMessagesFromSqs(anyInt(), anyInt());
        verify(mpfKafkaConsumer, never()).processSqsMessages(anyList());
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();
        verify(mpfKafkaConsumer, never()).pauseMessageConsumption();
    }

    @Test
    public void pollSqsActivePauseStartTest() {
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getMockMessagePipeline().withMpfSqsConfiguration(null);
        spiedMessagePipeline = spy(new TLMessagePipeline(pipelineManager, messagePipelineConfig, DEAD_LETTER_QUEUE, mpfSqsClient));
        spiedMessagePipeline.clearPauseType(TLMessagePipeline.PauseType.SQS_POLL);
        spiedMessagePipeline.start().test().assertNoErrors();

        spiedMessagePipeline.pollSqs().test().assertNoErrors().assertValue(value -> value.get(0).equals(-1));

        verify(mpfSqsClient, never()).receiveAndDecodeMessagesFromSqs(anyInt(), anyInt());
        verify(mpfKafkaConsumer, never()).processSqsMessages(anyList());
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();
        verify(mpfKafkaConsumer, never()).pauseMessageConsumption();
    }

    @Test
    public void pollSqsEmptyResponseTest() {
        when(mpfSqsClient.receiveAndDecodeMessagesFromSqs(anyInt(), anyInt())).thenReturn(Single.just(List.of()));
        spiedMessagePipeline.start().test().assertNoErrors();
        spiedMessagePipeline.pollSqs().test().assertNoErrors();

        verify(mpfSqsClient, times(numberOfConsumers)).receiveAndDecodeMessagesFromSqs(anyInt(), anyInt());
        verify(mpfSqsClient, never()).deleteSqsMessages(anyList());
        verify(mpfKafkaConsumer, never()).processSqsMessages(anyList());
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();
        verify(mpfKafkaConsumer, never()).pauseMessageConsumption();
    }

    @Test
    public void pollSqsPollOnceTest() {
        List<KafkaConsumerRecord<String, String>> receivedRecords = getMockReceiveMessageResponse();
        when(mpfSqsClient.receiveAndDecodeMessagesFromSqs(anyInt(), anyInt()))
                .thenReturn(Single.just(receivedRecords));
        when(mpfSqsClient.deleteSqsMessages(anyList())).thenReturn(Completable.complete());
        when(mpfSqsClient.changeMessageVisibilityBatch(anyList())).thenReturn(Completable.complete());
        spiedMessagePipeline.start().test().assertNoErrors();
        spiedMessagePipeline.pollSqsOnce().test().assertNoErrors();

        verify(mpfSqsClient, times(1)).receiveAndDecodeMessagesFromSqs(anyInt(), anyInt());
        verify(mpfSqsClient, times(1)).deleteSqsMessages(anyList());
        verify(mpfKafkaConsumer, times(1)).processSqsMessages(anyList());
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();
        verify(mpfKafkaConsumer, never()).pauseMessageConsumption();
    }

    @Test
    public void pollSqsPollOnceMaxMessagesTest() {
        List<KafkaConsumerRecord<String, String>> receivedRecords = getMockReceiveMessageMaxResponse();
        when(mpfSqsClient.receiveAndDecodeMessagesFromSqs(anyInt(), anyInt()))
                .thenReturn(Single.just(receivedRecords));
        when(mpfSqsClient.deleteSqsMessages(anyList())).thenReturn(Completable.complete());
        when(mpfSqsClient.changeMessageVisibilityBatch(anyList())).thenReturn(Completable.complete());
        spiedMessagePipeline.start().test().assertNoErrors();
        spiedMessagePipeline.pollSqsOnce().test().assertNoErrors();

        // 1 initial poll + 2 poll for each consumer since we went over the max messages in first poll = 3 polls
        verify(mpfSqsClient, times(3)).receiveAndDecodeMessagesFromSqs(anyInt(), anyInt());
        verify(mpfSqsClient, times(3)).deleteSqsMessages(anyList());
        verify(mpfKafkaConsumer, times(3)).processSqsMessages(anyList());
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();
        verify(mpfKafkaConsumer, never()).pauseMessageConsumption();
    }

    @Test
    public void pollSqsPollOnceMaxMessagesOnceTest() {
        List<KafkaConsumerRecord<String, String>> receivedRecords = getMockReceiveMessageMaxResponse();
        when(mpfSqsClient.receiveAndDecodeMessagesFromSqs(anyInt(), anyInt()))
                .thenReturn(Single.just(receivedRecords))
                .thenReturn(Single.just(List.of()));
        when(mpfSqsClient.deleteSqsMessages(anyList())).thenReturn(Completable.complete());
        when(mpfSqsClient.changeMessageVisibilityBatch(anyList())).thenReturn(Completable.complete());
        spiedMessagePipeline.start().test().assertNoErrors();
        spiedMessagePipeline.pollSqsOnce().test().assertNoErrors()
                .assertValue(pollSizes -> pollSizes.stream().anyMatch(size -> size > 0));

        // 1 initial poll + 2 poll for each consumer since we went over the max messages in first poll = 3 polls
        verify(mpfSqsClient, times(3)).receiveAndDecodeMessagesFromSqs(anyInt(), anyInt());
        // Only the first poll received messages
        verify(mpfSqsClient, times(1)).deleteSqsMessages(anyList());
        verify(mpfKafkaConsumer, times(1)).processSqsMessages(anyList());
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();
        verify(mpfKafkaConsumer, never()).pauseMessageConsumption();
    }

    @Test
    public void pollSqsLocalTest() {
        mockStatic(PropertiesUtils.class);
        when(PropertiesUtils.isLocal()).thenReturn(true);
        when(mpfSqsClient.receiveAndDecodeMessagesFromSqs(anyInt(), anyInt())).thenReturn(Single.just(List.of()));
        spiedMessagePipeline.start().test().assertNoErrors();
        spiedMessagePipeline.pollSqs().test().assertNoErrors();

        verify(mpfSqsClient, never()).receiveAndDecodeMessagesFromSqs(anyInt(), anyInt());
        verify(mpfSqsClient, never()).deleteSqsMessages(anyList());
        verify(mpfKafkaConsumer, never()).processSqsMessages(anyList());
        verify(mpfKafkaConsumer, never()).resumeMessageConsumption();
        verify(mpfKafkaConsumer, never()).pauseMessageConsumption();
    }

    @Test
    public void testPipelineIsPaused() {
        when(pipelineManager.isPausedForStartup()).thenReturn(false);
        when(pipelineManager.isPausedForSqsProcessing()).thenReturn(false);
        assertFalse(spiedMessagePipeline.isPaused());

        spiedMessagePipeline.pauseAllConsumers(TLMessagePipeline.PauseType.HEALTH_CHECK);
        assertTrue(spiedMessagePipeline.isPaused());

        spiedMessagePipeline.clearPauseType(TLMessagePipeline.PauseType.HEALTH_CHECK);
        assertFalse(spiedMessagePipeline.isPaused());

        when(pipelineManager.isPausedForStartup()).thenReturn(true);
        assertTrue(spiedMessagePipeline.isPaused());

        when(pipelineManager.isPausedForStartup()).thenReturn(false);
        when(pipelineManager.isPausedForSqsProcessing()).thenReturn(true);
        assertTrue(spiedMessagePipeline.isPaused());
    }

    private List<KafkaConsumerRecord<String, String>> getMockReceiveMessageResponse() {
        KafkaConsumerRecord<String, String> mockKafkaConsumerRecord = getMockKafkaConsumerRecord();
        mockKafkaConsumerRecord.getDelegate().record().headers().add(RECEIPT_HANDLE_HEADER, "receiptHandle".getBytes());
        mockKafkaConsumerRecord.getDelegate().record().headers().add(MESSAGE_ID_HEADER, "messageId".getBytes());
        mockKafkaConsumerRecord.getDelegate().record().headers().add(RECEIVE_COUNT_HEADER, "5".getBytes());
        return List.of(mockKafkaConsumerRecord);
    }

    private List<KafkaConsumerRecord<String, String>> getMockReceiveMessageMaxResponse() {
        List<KafkaConsumerRecord<String, String>> records = new ArrayList<>();
        for (int i = 0; i <= 10; i++){
            KafkaConsumerRecord<String, String> mockKafkaConsumerRecord = getMockKafkaConsumerRecord();
            mockKafkaConsumerRecord.getDelegate().record().headers().add(RECEIPT_HANDLE_HEADER, ("receiptHandle" + i).getBytes());
            mockKafkaConsumerRecord.getDelegate().record().headers().add(MESSAGE_ID_HEADER, ("messageId" + i).getBytes());
            mockKafkaConsumerRecord.getDelegate().record().headers().add(RECEIVE_COUNT_HEADER, "5".getBytes());
            records.add(mockKafkaConsumerRecord);
        }
        return records;
    }
}

