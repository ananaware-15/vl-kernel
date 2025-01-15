/*
 *  Copyright (C) 2024. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageContext;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFContext;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.messages.TLDeciderMessageReturn;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv7.KernelConfigurationSettingsTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.deploymentconfigurationtypedefinitionv7.MpfConfigurationSettingTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev4.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev4.ApplicationManagerFetchAppMessageInfoResponseV4;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.TLLauncher;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.exceptions.MPFReBalancingInProgressException;
import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import com.tracelink.dnp.sdk.health.liveness.LivenessStatus;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapter;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.controller.MPFController;
import com.tracelink.dnp.sdk.mpf.controller.MPFControllerTest;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.sqs.MPFSqsClient;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.observers.TestObserver;
import io.reactivex.plugins.RxJavaPlugins;
import io.reactivex.schedulers.Schedulers;
import io.reactivex.schedulers.TestScheduler;
import io.vertx.core.Future;
import io.vertx.core.Handler;
import io.vertx.core.impl.future.SucceededFuture;
import io.vertx.core.json.Json;
import io.vertx.kafka.client.consumer.OffsetAndMetadata;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordImpl;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordsImpl;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.impl.AsyncResultSingle;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumer;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecords;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.kafka.clients.consumer.CommitFailedException;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.TimeoutException;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.record.TimestampType;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TestName;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.ArgumentMatchers;
import org.mockito.Captor;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.RECEIVE_COUNT_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.S3_EXCEPTION_ENCOUNTERED_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.SQS_PROCESSING_EXCEPTION_ENCOUNTERED_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.SQS_THROTTLING_ERROR_ENCOUNTERED_HEADER;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.CONSUMER_BATCH_ID_KEY;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.CONSUMER_CLIENT_ID_KEY;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.KAFKA_CONSUMER_RE_BALANCING_WARNING_LOG;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.MAX_PROCESSING_TIME_BUFFER;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.MPF_CONSUMER_HEALTH_CHECK_FAILURE_COUNT;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.MPF_CONSUMER_SESSION_TIMEOUT_MS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.BATCH_CONSUMER_MAX_CONCURRENT_MESSAGES;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.BATCH_CONSUMER_MAX_POLL_RECORDS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONSUMER_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONSUMER_MAX_POLL_RECORDS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONSUMER_POLL_INTERVAL_MS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MAX_MESSAGE_PROCESSING_TIME_IN_MINS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OFFSET;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.TOPIC;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockS3ThrottlingException;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.COMMIT_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.CONSUMER_RESTART_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_CONSUMER_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_CONSUMER_PARTITION_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_FILE_SIZE_SUMMARY;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_IDLE_TIMER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PARTITION_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PARTITION_NUMBER_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_TOPIC_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.POLL_COMPLETION_TIMER;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_PARTITION_GROUP;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anySet;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doCallRealMethod;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.spy;
import static org.powermock.api.mockito.PowerMockito.verifyStatic;
import static org.powermock.api.mockito.PowerMockito.whenNew;

/**
 * Test class for MPFKafkaConsumer.
 * <p>
 * Create 30JUN2020
 *
 * @author jlaske
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({MPFKafkaConsumer.class, ClassLoader.class, KafkaConsumer.class, JsonSchemaManager.class,
        MPFKafkaProducer.class, LivenessManager.class, TLLauncher.class, RedisClientHolder.class, Instant.class,
        MessageUtils.class, PropertiesUtils.class, AtomicReference.class})
public class MPFKafkaConsumerTest extends MPFTestBaseHelper {

    @Rule
    public TestName name = new TestName();

    public static final int TIME_TO_SLEEP = 5000;

    private ContextLogger contextLogger;

    private KafkaConsumer<String, String> kafkaConsumer;
    private io.vertx.kafka.client.consumer.KafkaConsumer<String, String> kafkaConsumerDelegate;
    private TLMessagePipelineManager spiedPipelineManager;
    private TLMessagePipeline messagePipeline;
    private MPFSqsClient mpfSqsClient;
    private MPFKafkaConsumer mpfKafkaConsumer;
    private MPFKafkaConsumer spiedMpfKafkaConsumer;
    private DefaultMetricRegistry registry;
    private DistributionSummary mockedSummary;
    private MPFKafkaConsumer spiedBatchMpfKafkaConsumer;
    private MPFKafkaConfig consumerConfig;
    private MPFController controller;
    private OffsetTracker offsetTracker;
    private LivenessManager livenessManager;
    private LivenessStatus livenessStatus;
    private Timer messageIdleTimer;
    private Timer commitTimer;
    private AtomicReference<Timer.Sample> atomicReference;
    private Timer pollCompletionTimer;
    private Counter consumerRestartCounter;
    private static TestScheduler testScheduler;
    private static TestScheduler testComputationScheduler;
    private static Vertx vertx;
    private static volatile AtomicInteger numHealthCheckFailures;
    private AtomicReference<Handler<Long>> healthCheckHandler;
    private AtomicReference<Handler<Long>> pausePollingHandler;
    private Clock clock;
    private static final long POLLING_INTERVAL_SEC = MAX_MESSAGE_PROCESSING_TIME_IN_MINS * 30;
    private static final long HEALTH_CHECK_TIMER_ID = 1L;
    private static final long PAUSE_POLLING_TIMER_ID = 2L;
    private static final Set<io.vertx.kafka.client.common.TopicPartition> TOPIC_PARTITION_SET =
            Set.of(new io.vertx.kafka.client.common.TopicPartition(TOPIC, PARTITION));

    @Captor
    ArgumentCaptor<Handler<Set<io.vertx.kafka.client.common.TopicPartition>>> partitionsRevokedCapture = ArgumentCaptor.forClass(Handler.class);

    @Captor
    ArgumentCaptor<Handler<Set<io.vertx.kafka.client.common.TopicPartition>>> partitionsAssignedCapture = ArgumentCaptor.forClass(Handler.class);

    @TLMessageHandler(
            messageType = "app1:decider-message-type:v1",
            messageService = "app1:decider-message-service:v1"
    )
    public static class TLDeciderTest extends TLDeciderMessageHandlerRx {

        @Override
        public Single<TLDeciderMessageReturn> processMessage(DnpContextRx dnpContextRx, MPFContext mpfContext,
                                                             TLObject payload) {
            return null;
        }
    }

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", MPFKafkaConsumerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        testScheduler = new TestScheduler();
        testComputationScheduler = new TestScheduler();
        RxJavaPlugins.setIoSchedulerHandler(s -> testScheduler);
        RxJavaPlugins.setComputationSchedulerHandler(s -> testComputationScheduler);
        numHealthCheckFailures = new AtomicInteger(0);
        System.setProperty("local", "false");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", MPFKafkaConsumerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        init();
        offsetTracker = Mockito.mock(OffsetTracker.class);
        doNothing().when(offsetTracker).updateRecordWithMessageId(any(), any());
        doNothing().when(offsetTracker).disableTimeBasedBatching();
        doReturn(Completable.complete()).when(offsetTracker).postMessageProcessing(any());
        doReturn(Completable.complete()).when(offsetTracker).postMessageProcessing(any(), anyBoolean());
        doReturn(Completable.complete()).when(offsetTracker).executePreCommitHookAndCommitRecords(anyString(), anyBoolean());
        doAnswer(i -> Single.just(i.getArgument(1))).when(offsetTracker).setHandlers(any(), anyMap());
        doAnswer(i -> Single.just(i.getArgument(0))).when(offsetTracker).appendRecord(any());
        whenNew(OffsetTracker.class).withAnyArguments().thenReturn(offsetTracker);

        ClassLoader classLoader = mock(ClassLoader.class);
        Class clazz = ApplicationManagerFetchAppMessageInfoResponseV4.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);

        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        ModuleContext.ModuleContextBuilder builder = ModuleContext.builder(config).withModuleClassLoader(classLoader);

        ModuleContext moduleContext = MPFTestBaseHelper.moduleContext;
        // Special case
        if (name.getMethodName().contains("MaxWaitCycles")) {
            builder = builder.withKernelConfiguration(new KernelConfigurationSettingsTypeDefinition()
                    .withMpfConfigurationSetting(new MpfConfigurationSettingTypeDefinition()
                            .withMaxWaitCycles(6)));
            moduleContext = builder.build();
        }

        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        PowerMockito.mockStatic(JsonSchemaManager.class);
        Mockito.when(JsonSchemaManager.getInstance(moduleContext)).thenReturn(jsonSchemaManager);
        Mockito.when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.complete());

        TLMessageHandlerRegistry handlerRegistry = new TLMessageHandlerRegistry();
        handlerRegistry.getDeciderHandlers().addDeciderMessageService(DECIDER_MESSAGE_SERVICE, DECIDER_MESSAGE_TYPE);

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));
        when(contextLogger.createChildLogger()).thenReturn(contextLogger);

        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));

        mockStatic(MPFKafkaProducer.class);
        MPFKafkaProducer kafProducer = mock(MPFKafkaProducer.class);
        Mockito.when(MPFKafkaProducer.getInstance()).thenReturn(kafProducer);
        Mockito.when(kafProducer.createKafkaProducer()).thenReturn(Completable.complete());
        PowerMockito.doNothing().when(MPFKafkaProducer.class, "init", any(Vertx.class), any(ModuleContext.class));

        controller = mock(MPFController.class);
        when(controller.wrapInMetricsCompletable(any(Completable.class), any())).thenReturn(Completable.complete());

        KafkaConsumer mockKafkaConsumer = mock(KafkaConsumer.class);
        kafkaConsumer = mockKafkaConsumer;

        kafkaConsumerDelegate = mock(io.vertx.kafka.client.consumer.KafkaConsumer.class);
        when(kafkaConsumerDelegate.commit(anyMap())).thenReturn(Future.succeededFuture());

        when(kafkaConsumer.getDelegate()).thenReturn(kafkaConsumerDelegate);
        when(kafkaConsumer.rxSubscribe(anySet())).thenReturn(Completable.complete());
        when(kafkaConsumer.rxClose()).thenReturn(Completable.complete());
        when(kafkaConsumer.rxCommit()).thenReturn(Completable.complete());
        when(kafkaConsumer.rxSeek(any(io.vertx.kafka.client.common.TopicPartition.class), anyLong()))
                .thenReturn(Completable.complete());
        when(kafkaConsumer.rxBeginningOffsets(any(io.vertx.kafka.client.common.TopicPartition.class)))
                .thenReturn(Single.just(0L));
        when(kafkaConsumer.toObservable()).thenReturn(consumerRecordObservable);

        when(kafkaConsumer.rxPause(anySet())).thenReturn(Completable.complete());
        when(kafkaConsumer.rxResume(anySet())).thenReturn(Completable.complete());
        when(kafkaConsumer.rxAssignment()).thenReturn(Single.just(TOPIC_PARTITION_SET));
        when(kafkaConsumer.rxPaused()).thenReturn(Single.just(TOPIC_PARTITION_SET));
        when(kafkaConsumer.rxPoll(any(Duration.class)))
                .thenReturn(Single.just(getMockEmptyKafkaConsumerRecords()));
        when(kafkaConsumer.rxCommitted(any(io.vertx.kafka.client.common.TopicPartition.class)))
                .thenReturn(Single.just(new OffsetAndMetadata().setOffset(OFFSET)));

        when(kafkaConsumerDelegate.commit(anyMap())).thenReturn(Future.succeededFuture());

        doReturn(kafkaConsumer).when(kafkaConsumer).partitionsRevokedHandler(partitionsRevokedCapture.capture());
        doReturn(kafkaConsumer).when(kafkaConsumer).partitionsAssignedHandler(partitionsAssignedCapture.capture());

        mockStatic(KafkaConsumer.class);
        when(KafkaConsumer.create(any(Vertx.class), anyMap())).thenReturn(mockKafkaConsumer);

        livenessManager = mock(LivenessManager.class);
        mockStatic(LivenessManager.class);
        when(LivenessManager.getInstance()).thenReturn(livenessManager);
        livenessStatus = mock(LivenessStatus.class);
        when(livenessStatus.getIsAlive()).thenReturn(true);
        when(livenessManager.getLivenessStatus()).thenReturn(livenessStatus);

        mockStatic(TLLauncher.class);
        when(TLLauncher.isShutdownInProgress()).thenReturn(false);

        Set<String> topicsToPoll = new HashSet<>(Collections.singletonList(TOPIC));
        consumerConfig = new MPFKafkaConfig()
                .withConsumerGroupName(CONSUMER_GROUP_NAME)
                .withConsumerMaxPollRecords(CONSUMER_MAX_POLL_RECORDS)
                .withConsumerPollIntervalMs(CONSUMER_POLL_INTERVAL_MS)
                .withMaxMessageProcessingTimeInMins(MAX_MESSAGE_PROCESSING_TIME_IN_MINS)
                .withTopicsToPoll(topicsToPoll);

        vertx = mock(Vertx.class);
        spiedPipelineManager = spy(new TLMessagePipelineManager(moduleContext, vertx, handlerRegistry));
        when(spiedPipelineManager.isPausedForStartup()).thenReturn(false);
        doReturn(Completable.complete()).when(spiedPipelineManager).handleSqsRateLimitError(anyList());
        when(spiedPipelineManager.isPausedForSqsProcessing()).thenReturn(false);
        when(spiedPipelineManager.getContextLogger()).thenReturn(contextLogger);
        messagePipeline = mock(TLMessagePipeline.class);
        when(messagePipeline.getPipelineManager()).thenReturn(spiedPipelineManager);

        when(msgPipelineManagerRegistry.isAppStartUpComplete()).thenReturn(true);

        registry = DefaultMetricRegistry.instance(moduleContext);

        healthCheckHandler = new AtomicReference<>();
        pausePollingHandler = new AtomicReference<>();
        doAnswer(invocation -> {
            if (!healthCheckHandler.compareAndSet(null, invocation.getArgument(1))) {
                pausePollingHandler.compareAndSet(null, invocation.getArgument(1));
                return PAUSE_POLLING_TIMER_ID;
            } else {
                return HEALTH_CHECK_TIMER_ID;
            }
        }).when(vertx).setPeriodic(anyLong(), any());
        doAnswer(invocation -> {
            Handler<Long> handler = invocation.getArgument(1);
            handler.handle(0L);
            return 0L;
        }).when(vertx).setTimer(anyLong(), any());
        doReturn(true).when(vertx).cancelTimer(anyLong());
        clock = Clock.fixed(Instant.ofEpochMilli(0), ZoneId.systemDefault());
        mockStatic(Instant.class);
        when(Instant.now()).thenAnswer(inv -> clock.instant());

        pollCompletionTimer = mock(Timer.class);
        messageIdleTimer = mock(Timer.class);
        commitTimer = mock(Timer.class);
        consumerRestartCounter = mock(Counter.class);
        atomicReference = PowerMockito.mock(AtomicReference.class);
        whenNew(AtomicReference.class).withNoArguments().thenReturn(atomicReference);
        doCallRealMethod().when(atomicReference).get();
        doCallRealMethod().when(atomicReference).getAndSet(any());
        doCallRealMethod().when(atomicReference).set(any());
        doReturn(pollCompletionTimer).when(registry).timer(any(Class.class), eq(POLL_COMPLETION_TIMER), anyList());
        doReturn(messageIdleTimer).when(registry).timer(any(Class.class), eq(MESSAGE_IDLE_TIMER), anyList());
        doReturn(commitTimer).when(registry).timer(any(Class.class), eq(COMMIT_TIMER), anyList());
        doReturn(consumerRestartCounter).when(registry).counter(any(Class.class), eq(CONSUMER_RESTART_COUNTER), ArgumentMatchers.<Pair<String, String>>any());
        mpfKafkaConsumer = new MPFKafkaConsumer(messagePipeline, consumerConfig, controller, 0, null);
        spiedMpfKafkaConsumer = spy(mpfKafkaConsumer);

        io.vertx.kafka.client.common.TopicPartition topicPartition =
                new io.vertx.kafka.client.common.TopicPartition(TOPIC, PARTITION);
        Whitebox.invokeMethod(spiedMpfKafkaConsumer, "assignPartitions", Set.of(topicPartition));

        MPFKafkaConfig batchConsumerConfig = new MPFKafkaConfig()
                .withConsumerGroupName(CONSUMER_GROUP_NAME)
                .withConsumerMaxPollRecords(CONSUMER_MAX_POLL_RECORDS)
                .withBatchConsumerMaxConcurrentMessages(BATCH_CONSUMER_MAX_CONCURRENT_MESSAGES)
                .withBatchConsumerMaxPollRecords(BATCH_CONSUMER_MAX_POLL_RECORDS)
                .withConsumerPollIntervalMs(CONSUMER_POLL_INTERVAL_MS)
                .withMaxMessageProcessingTimeInMins(MAX_MESSAGE_PROCESSING_TIME_IN_MINS)
                .withTopicsToPoll(topicsToPoll)
                .withBatchProcessingEnabled(true);
        MPFKafkaConsumer batchMpfKafkaConsumer = new MPFKafkaConsumer(messagePipeline, batchConsumerConfig, controller, 1, null);
        spiedBatchMpfKafkaConsumer = spy(batchMpfKafkaConsumer);

        Whitebox.invokeMethod(spiedBatchMpfKafkaConsumer, "assignPartitions", Set.of(topicPartition));

        mockedSummary = mock(DistributionSummary.class);
        doNothing().when(mockedSummary).record(anyDouble());
        doReturn(mockedSummary).when(registry).summary(eq(MPFKafkaConsumer.class.getName()), eq(MESSAGE_FILE_SIZE_SUMMARY), anyDouble(), anyBoolean(),
                anyList());

        mpfSqsClient = mock(MPFSqsClient.class);
        when(mpfSqsClient.sendMessageBatchToSqs(any(), anyBoolean())).thenReturn(Completable.complete());
        when(mpfSqsClient.changeMessageVisibilityBatch(any())).thenReturn(Completable.complete());
        when(spiedPipelineManager.getMpfSqsClient()).thenReturn(mpfSqsClient);

        mockStatic(RedisClientHolder.class);
        redisClient = mock(RedisClient.class);
        when(RedisClientHolder.getInstance(any())).thenReturn(redisClient);
        when(redisClient.rxGetHashFieldValue(eq("GLOBAL_MESSAGE_FLOW_SERVICES"), anyString()))
                .thenReturn(Single.just("[mockedMessageServiceFQN]"));

    }

    @Test
    public void startPollTrueSuccessTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());
        ArgumentCaptor<Map<String, String>> configCaptor = ArgumentCaptor.forClass(Map.class);

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class)))
                .thenReturn(Completable.complete());

        moduleContext.getConfigMap().put(MPF_CONSUMER_SESSION_TIMEOUT_MS, 30000);

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        verifyStatic(KafkaConsumer.class, times(1));
        KafkaConsumer.create(any(Vertx.class), configCaptor.capture());

        Map<String, String> config = configCaptor.getValue();
        assertEquals("30000", config.get("session.timeout.ms"));
        String expectedMaxPollInterval = String.valueOf((MAX_MESSAGE_PROCESSING_TIME_IN_MINS * 60000)
                + MAX_PROCESSING_TIME_BUFFER);
        assertEquals(expectedMaxPollInterval, config.get("max.poll.interval.ms"));
        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume();
        verify(kafkaConsumer, atLeastOnce()).pause();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(controller).processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
        verify(kafkaConsumer, never()).rxCommit();
        verify(registry, atLeastOnce()).summary(eq(MPFKafkaConsumer.class.getName()), eq(MESSAGE_FILE_SIZE_SUMMARY),
                anyDouble(), anyBoolean(), anyList());
        verify(pollCompletionTimer).record(anyLong(), any(TimeUnit.class));
        verify(messageIdleTimer).record(anyLong(), any(TimeUnit.class));
        verify(commitTimer, never()).record(anyLong(), any(TimeUnit.class));
        assertTrue(StringUtils.isNotEmpty(spiedMpfKafkaConsumer.contextLogger.getBusinessContext().get(CONSUMER_CLIENT_ID_KEY)));
        assertTrue(StringUtils.isNotEmpty(spiedMpfKafkaConsumer.contextLogger.getBusinessContext().get(CONSUMER_BATCH_ID_KEY)));
    }

    @Test
    public void startPollLoopTrueSuccessTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());
        ArgumentCaptor<Map<String, String>> configCaptor = ArgumentCaptor.forClass(Map.class);

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class)))
                .thenReturn(Completable.complete());

        moduleContext.getConfigMap().put(MPF_CONSUMER_SESSION_TIMEOUT_MS, 30000);

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        verifyStatic(KafkaConsumer.class, times(2));
        KafkaConsumer.create(any(Vertx.class), configCaptor.capture());

        Map<String, String> config = configCaptor.getValue();
        assertEquals("30000", config.get("session.timeout.ms"));
        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume();
        verify(kafkaConsumer, atLeastOnce()).pause();
        verify(kafkaConsumer, times(2)).rxSubscribe(anySet());
        verify(controller, times(2)).processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
        verify(kafkaConsumer, never()).rxCommit();
        verify(registry, atLeastOnce()).summary(eq(MPFKafkaConsumer.class.getName()), eq(MESSAGE_FILE_SIZE_SUMMARY),
                anyDouble(), anyBoolean(), anyList());
        verify(pollCompletionTimer, times(2)).record(anyLong(), any(TimeUnit.class));
        verify(messageIdleTimer, times(2)).record(anyLong(), any(TimeUnit.class));
        verify(commitTimer).record(anyLong(), any(TimeUnit.class));
        assertTrue(StringUtils.isNotEmpty(spiedMpfKafkaConsumer.contextLogger.getBusinessContext().get(CONSUMER_CLIENT_ID_KEY)));
        assertTrue(StringUtils.isNotEmpty(spiedMpfKafkaConsumer.contextLogger.getBusinessContext().get(CONSUMER_BATCH_ID_KEY)));
    }

    @Test
    public void startPollTrueSuccessBatchTest() {
        assertFalse(spiedBatchMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecordWithBatchProcessing(any(KafkaConsumerRecord.class), any(MessageAdapter.class),
                any(OffsetTracker.class)))
                .thenReturn(Completable.complete()
                        .delay(TIME_TO_SLEEP, TimeUnit.MILLISECONDS, Schedulers.io()));

        int numRecords = 11;
        when(kafkaConsumer.toObservable()).thenReturn(Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()))
                .repeat(numRecords));

        spiedBatchMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP/2, TimeUnit.MILLISECONDS);
        assertFalse(spiedBatchMpfKafkaConsumer.isOuterBatchPollComplete());
        verify(controller, times(5)).processConsumerRecordWithBatchProcessing(any(KafkaConsumerRecord.class),
                any(MessageAdapter.class), any(OffsetTracker.class));
        verify(pollCompletionTimer, times(0)).record(anyLong(), any(TimeUnit.class));

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        verify(controller, times(10)).processConsumerRecordWithBatchProcessing(any(KafkaConsumerRecord.class),
                any(MessageAdapter.class), any(OffsetTracker.class));
        verify(pollCompletionTimer, times(1)).record(anyLong(), any(TimeUnit.class));

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        verify(controller, times(numRecords)).processConsumerRecordWithBatchProcessing(any(KafkaConsumerRecord.class),
                any(MessageAdapter.class), any(OffsetTracker.class));
        verify(pollCompletionTimer, times(2)).record(anyLong(), any(TimeUnit.class));
        verify(offsetTracker, times(0)).executePreCommitHookAndCommitRecords(anyString(), anyBoolean());
        assertFalse(spiedBatchMpfKafkaConsumer.isOuterBatchPollComplete());
        spiedBatchMpfKafkaConsumer.consumerCommit(List.of())
                .test()
                .awaitCount(1)
                .assertResult();
        verify(kafkaConsumer, never()).resume();

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        verify(controller, times(numRecords)).processConsumerRecordWithBatchProcessing(any(KafkaConsumerRecord.class),
                any(MessageAdapter.class), any(OffsetTracker.class));
        verify(pollCompletionTimer, times(3)).record(anyLong(), any(TimeUnit.class));
        verify(offsetTracker, times(1)).executePreCommitHookAndCommitRecords(anyString(), anyBoolean());
        assertTrue(spiedBatchMpfKafkaConsumer.isOuterBatchPollComplete());

        spiedBatchMpfKafkaConsumer.consumerCommit(List.of())
                .test()
                .awaitCount(1)
                .assertResult();
        verify(kafkaConsumer, never()).resume();
        when(offsetTracker.hasPollFinishedProcessing()).thenReturn(true);

        spiedBatchMpfKafkaConsumer.consumerCommit(List.of())
                .test()
                .awaitCount(1)
                .assertResult();

        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, times(1)).resume();
        verify(kafkaConsumer, times(1)).pause();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(controller, times(numRecords)).processConsumerRecordWithBatchProcessing(any(KafkaConsumerRecord.class),
                any(MessageAdapter.class), any(OffsetTracker.class));
        verify(kafkaConsumer, never()).rxCommit();
        verify(kafkaConsumerDelegate, never()).commit(anyMap());
        verify(registry, atLeastOnce()).summary(eq(MPFKafkaConsumer.class.getName()), eq(MESSAGE_FILE_SIZE_SUMMARY),
                anyDouble(), anyBoolean(), anyList());
        verify(messageIdleTimer, times(numRecords)).record(anyLong(), any(TimeUnit.class));
        verify(commitTimer, never()).record(anyLong(), any(TimeUnit.class));
        assertTrue(StringUtils.isNotEmpty(spiedMpfKafkaConsumer.contextLogger.getBusinessContext().get(CONSUMER_CLIENT_ID_KEY)));
        assertTrue(StringUtils.isNotEmpty(spiedMpfKafkaConsumer.contextLogger.getBusinessContext().get(CONSUMER_BATCH_ID_KEY)));

        spiedBatchMpfKafkaConsumer.consumerCommit(List.of(getMockKafkaConsumerRecord()))
                .test()
                .awaitCount(1)
                .assertNoErrors();
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        verify(commitTimer, never()).record(anyLong(), any(TimeUnit.class));
        spiedBatchMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        verify(atomicReference, times(5)).getAndSet(eq(null));
        verify(commitTimer, times(1)).record(anyLong(), any(TimeUnit.class));
    }

    @Test
    public void startPollFalseSuccessTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(false)
                .test()
                .assertResult()
                .awaitCount(1);

        verify(kafkaConsumer, never()).toObservable();
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, never()).pause();
        verify(kafkaConsumer, never()).rxSubscribe(anySet());
        verify(pollCompletionTimer, never()).record(anyLong(), any(TimeUnit.class));
        verify(messageIdleTimer, never()).record(anyLong(), any(TimeUnit.class));
    }

    @Test
    public void stopPollSuccessTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(true)
                .andThen(spiedMpfKafkaConsumer.stopPoll())
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        assertTrue(spiedMpfKafkaConsumer.isShuttingDown());
        verify(kafkaConsumer, times(1)).rxClose();
    }

    @Test
    public void stopPollCloseWhileProcessingTest_liveness() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());
        when(livenessStatus.getIsAlive()).thenReturn(false);

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any()))
                .thenReturn(Completable.complete().delay(TIME_TO_SLEEP, TimeUnit.MILLISECONDS));

        spiedMpfKafkaConsumer.startPoll(true)
                .andThen(spiedMpfKafkaConsumer.stopPoll())
                .test()
                .assertResult()
                .awaitCount(1);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        assertTrue(spiedMpfKafkaConsumer.isShuttingDown());
        verify(kafkaConsumer, times(1)).rxClose();
        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, times(1)).pause();
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(controller).processConsumerRecord(any(KafkaConsumerRecord.class), any());
        verify(kafkaConsumerDelegate, never()).commit(anyMap());
    }

    @Test
    public void stopPollCloseWhileProcessingTest_shuttingDown() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());
        when(TLLauncher.isShutdownInProgress()).thenReturn(true);

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any()))
                .thenReturn(Completable.complete().delay(TIME_TO_SLEEP, TimeUnit.MILLISECONDS));

        spiedMpfKafkaConsumer.startPoll(true)
                .andThen(spiedMpfKafkaConsumer.stopPoll())
                .test()
                .assertResult()
                .awaitCount(1);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        assertTrue(spiedMpfKafkaConsumer.isShuttingDown());
        verify(kafkaConsumer, times(1)).rxClose();
        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, times(1)).pause();
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(controller).processConsumerRecord(any(KafkaConsumerRecord.class), any());
        verify(kafkaConsumerDelegate, never()).commit(anyMap());
    }

    @Test
    public void stopPollCloseAfterProcessingTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any()))
                .thenReturn(Completable.fromCallable(() -> {
                    testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
                    return true;
                }));
        when(kafkaConsumerDelegate.commit(anyMap())).thenAnswer(invocation -> {
            verify(kafkaConsumer, times(1)).rxClose();
            return Future.succeededFuture();
        });

        spiedMpfKafkaConsumer.startPoll(true)
                .andThen(spiedMpfKafkaConsumer.stopPoll())
                .doOnComplete(() -> {
                    assertTrue(spiedMpfKafkaConsumer.isShuttingDown());
                    verify(kafkaConsumer, never()).rxClose();
                    verify(kafkaConsumer, atLeastOnce()).toObservable();
                    verify(kafkaConsumer, times(1)).pause();
                    verify(kafkaConsumer, never()).resume();
                    verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
                    testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
                    verify(controller).processConsumerRecord(any(KafkaConsumerRecord.class), any());
                })
                .test()
                .assertResult()
                .awaitCount(1);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        verify(kafkaConsumerDelegate, times(1)).commit(anyMap());
        verify(kafkaConsumer, times(1)).rxClose();
    }

    @Test
    public void kafkaTransactionFailureTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Completable.complete());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume();
        verify(kafkaConsumer, atLeastOnce()).pause();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(controller).processConsumerRecord(any(KafkaConsumerRecord.class), any());
        verify(kafkaConsumerDelegate).commit(anyMap());
    }

    @Test
    public void isMessageConsumptionPausedNoProcessingTest() {
        spiedMpfKafkaConsumer.isMessageConsumptionPaused().test().assertResult(false);
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any()))
                .thenReturn(Completable.complete().delay(TIME_TO_SLEEP, TimeUnit.MILLISECONDS));


        spiedMpfKafkaConsumer.init().test().assertResult().awaitCount(1);

        when(kafkaConsumer.demand())
                .thenReturn(Long.MAX_VALUE)
                .thenReturn(0L);

        spiedMpfKafkaConsumer.isMessageConsumptionPaused().test().assertResult(false);
        spiedMpfKafkaConsumer.isMessageConsumptionPaused().test().assertResult(true);
    }

    @Test
    public void isMessageConsumptionPausedWithProcessingTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any()))
                .thenReturn(Completable.complete().delay(TIME_TO_SLEEP, TimeUnit.MILLISECONDS));
        when(kafkaConsumer.demand())
                .thenReturn(Long.MAX_VALUE)
                .thenReturn(0L);

        spiedMpfKafkaConsumer.isMessageConsumptionPaused().test().assertResult(false);

        spiedMpfKafkaConsumer.startPoll(true)
                .andThen(Completable.fromAction(() -> {
                    spiedMpfKafkaConsumer.isMessageConsumptionPaused().test().assertResult(false);
                    spiedMpfKafkaConsumer.isMessageConsumptionPaused().test().assertResult(false);
                }))
                .test()
                .assertResult()
                .awaitCount(1);

        spiedMpfKafkaConsumer.stopPoll().test().assertResult().awaitCount(1);
    }

    @Test
    public void resumeKafkaConsumerWhileProcessingTest() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any()))
                .thenReturn(Completable.complete()
                        .delay(TIME_TO_SLEEP * 3, TimeUnit.MILLISECONDS, Schedulers.computation())
                        .doOnComplete(() -> contextLogger.info("Mock processing finished")));
        long startingOffset1 = 3L;
        KafkaConsumerRecords<String, String> mockRecords = getMockKafkaConsumerRecords(new PartitionGroupConfiguration(),
                false, TOPIC, PARTITION, startingOffset1, 5);
        when(kafkaConsumer.rxPoll(Duration.ZERO)).thenReturn(Single.just(mockRecords));
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(false)
                .andThen(Completable.defer(() -> spiedMpfKafkaConsumer.resumeMessageConsumption()))
                .test()
                .assertResult()
                .awaitCount(1);
        spiedMpfKafkaConsumer.pauseMessageConsumption()
                .doOnComplete(() -> pollWhilePaused(1))
                .andThen(spiedMpfKafkaConsumer.resumeMessageConsumption())
                .doOnComplete(() -> {
                    contextLogger.info("Resuming for pipeline");
                    verify(kafkaConsumer, atLeastOnce()).toObservable();
                    verify(kafkaConsumer, times(2)).pause();
                    verify(kafkaConsumer, times(0)).resume();
                    verify(kafkaConsumer, times(1)).rxPause(anySet());
                    verify(kafkaConsumer, never()).rxResume(anySet());
                    verify(kafkaConsumer, never()).rxSeek(any(io.vertx.kafka.client.common.TopicPartition.class), anyLong());
                    verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
                    verify(controller).processConsumerRecord(any(KafkaConsumerRecord.class), any());
                })
                .test()
                .awaitCount(1, () -> testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS))
                .assertResult();
        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP * 3, TimeUnit.MILLISECONDS);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        verify(kafkaConsumer, times(2)).pause();
        verify(kafkaConsumer, times(1)).resume();
        verify(kafkaConsumer, times(1)).rxPause(anySet());
        verify(kafkaConsumer, times(1)).rxResume(anySet());
        verify(kafkaConsumer, times(1)).rxSeek(any(io.vertx.kafka.client.common.TopicPartition.class), eq(OFFSET));
    }

    @Test
    public void resumeNoSeekTest() {
        when(kafkaConsumer.rxAssignment())
                .thenReturn(Single.error(new Exception("Expected error getting assignment")));
        resumeKafkaConsumer();
        verify(kafkaConsumer, never()).rxSeek(any(io.vertx.kafka.client.common.TopicPartition.class), anyLong());
        verify(kafkaConsumer, times(1)).rxPaused();
        verify(kafkaConsumer, times(2)).rxAssignment();
        verify(kafkaConsumer, times(0)).rxCommitted(any(io.vertx.kafka.client.common.TopicPartition.class));
        verify(kafkaConsumer, times(1)).pause();
        verify(kafkaConsumer, times(1)).resume();
        verify(kafkaConsumer, times(0)).rxPause(eq(TOPIC_PARTITION_SET));
        verify(kafkaConsumer, times(1)).rxResume(eq(TOPIC_PARTITION_SET));
        verify(kafkaConsumer, never()).rxPoll(any(Duration.class));
    }

    @Test
    public void resumeNoCommittedOffsetTest() {
        when(kafkaConsumer.rxCommitted(any(io.vertx.kafka.client.common.TopicPartition.class)))
                .thenReturn(AsyncResultSingle.toSingle(handler -> handler.handle(new SucceededFuture<>(null))));
        when(kafkaConsumer.rxBeginningOffsets(any(io.vertx.kafka.client.common.TopicPartition.class)))
                .thenReturn(Single.just(1L));

        testComputationScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        resumeKafkaConsumer();
        verify(kafkaConsumer, times(1)).rxSeek(any(io.vertx.kafka.client.common.TopicPartition.class), eq(1L));
        verify(kafkaConsumer, times(1)).rxPaused();
        verify(kafkaConsumer, times(2)).rxAssignment();
        verify(kafkaConsumer, times(2)).rxBeginningOffsets(any(io.vertx.kafka.client.common.TopicPartition.class));
        verify(kafkaConsumer, times(1)).rxCommitted(any(io.vertx.kafka.client.common.TopicPartition.class));
        verify(kafkaConsumer, times(1)).pause();
        verify(kafkaConsumer, times(1)).resume();
        verify(kafkaConsumer, times(1)).rxPause(eq(TOPIC_PARTITION_SET));
        verify(kafkaConsumer, times(1)).rxResume(eq(TOPIC_PARTITION_SET));
        verify(kafkaConsumer, never()).rxPoll(any(Duration.class));
    }

    @Test
    public void resumeInProgressNoPollTest() {
        when(kafkaConsumer.toObservable()).thenReturn(Observable.empty());

        spiedMpfKafkaConsumer.startPoll(false)
                .andThen(Completable.defer(() -> spiedMpfKafkaConsumer.resumeMessageConsumption()))
                .test()
                .awaitCount(1, () -> testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS))
                .assertResult();
        when(kafkaConsumer.rxAssignment())
                .thenReturn(Single.just(TOPIC_PARTITION_SET)
                        .delay(TIME_TO_SLEEP * 5, TimeUnit.MILLISECONDS, Schedulers.io()))
                .thenReturn(Single.just(TOPIC_PARTITION_SET));

        TestObserver<Void> observer = spiedMpfKafkaConsumer.pauseMessageConsumption()
                .mergeWith(spiedMpfKafkaConsumer.pauseMessageConsumption())
                .test();

        pollWhilePaused(1);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP * 3, TimeUnit.MILLISECONDS);
        observer.assertResult();

        verify(kafkaConsumer, atLeastOnce()).pause();
        verify(kafkaConsumer, times(2)).rxPause(eq(TOPIC_PARTITION_SET));
        verify(kafkaConsumer, times(2)).rxAssignment();
        verify(kafkaConsumer, times(1)).rxPoll(any(Duration.class));

        when(kafkaConsumer.rxPaused()).thenReturn(Single.just(TOPIC_PARTITION_SET)
                .delay(TIME_TO_SLEEP * 3, TimeUnit.MILLISECONDS, Schedulers.io()));
        observer = spiedMpfKafkaConsumer.resumeMessageConsumption()
                .test();

        pollWhilePaused(1);
        verify(kafkaConsumer, times(1)).rxPoll(any(Duration.class));

        testScheduler.advanceTimeBy(TIME_TO_SLEEP * 3, TimeUnit.MILLISECONDS);
        observer.assertResult();
        verify(kafkaConsumer, times(TOPIC_PARTITION_SET.size())).rxSeek(any(io.vertx.kafka.client.common.TopicPartition.class), anyLong());
        verify(kafkaConsumer, times(1)).rxPaused();
        verify(kafkaConsumer, times(1)).resume();
        verify(kafkaConsumer, times(1)).rxResume(eq(TOPIC_PARTITION_SET));
    }

    @Test
    public void resumeWithSeekTest() {
        KafkaConsumerRecords<String, String> mockKafkaRecords = getMockKafkaConsumerRecords(new PartitionGroupConfiguration());
        when(kafkaConsumer.rxPoll(Duration.ZERO)).thenReturn(Single.just(mockKafkaRecords));
        when(kafkaConsumer.toObservable()).thenReturn(Observable.fromIterable(List.of())); // ensure not processing
        spiedMpfKafkaConsumer.startPoll(false)
                .andThen(Completable.defer(() -> spiedMpfKafkaConsumer.resumeMessageConsumption()))
                .andThen(Completable.defer(() -> spiedMpfKafkaConsumer.pauseMessageConsumption()))
                .doOnComplete(() -> pollWhilePaused(1))
                .andThen(Completable.defer(() -> spiedMpfKafkaConsumer.resumeMessageConsumption()))
                .test()
                .awaitCount(1, () -> testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS))
                .assertResult();
        verify(kafkaConsumer, times(1)).rxSeek(eq(new io.vertx.kafka.client.common.TopicPartition(TOPIC, PARTITION)), eq(OFFSET));
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void resumeWithSeekToBeginningTest() {
        io.vertx.kafka.client.common.TopicPartition topicPartition = new io.vertx.kafka.client.common.TopicPartition(TOPIC, PARTITION);
        long startingOffset1 = 3L;
        long beginningOffset = 5L;
        when(kafkaConsumer.rxCommitted(topicPartition)).thenReturn(Single.just(new OffsetAndMetadata()
                .setOffset(startingOffset1)));
        when(kafkaConsumer.rxBeginningOffsets(eq(topicPartition))).thenReturn(Single.just(beginningOffset));
        when(kafkaConsumer.toObservable()).thenReturn(Observable.fromIterable(List.of())); // ensure not processing
        spiedMpfKafkaConsumer.startPoll(false)
                .andThen(Completable.defer(() -> spiedMpfKafkaConsumer.resumeMessageConsumption()))
                .andThen(Completable.defer(() -> spiedMpfKafkaConsumer.pauseMessageConsumption()))
                .andThen(Completable.defer(() -> spiedMpfKafkaConsumer.resumeMessageConsumption()))
                .test()
                .awaitCount(1, () -> testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS))
                .assertResult();
        verify(kafkaConsumer, times(1)).rxSeek(eq(new io.vertx.kafka.client.common.TopicPartition(TOPIC, PARTITION)), eq(beginningOffset));
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void resumeWithSeekMultiplePartitionsTest() {
        io.vertx.kafka.client.common.TopicPartition topicPartition1 = new io.vertx.kafka.client.common.TopicPartition(TOPIC, PARTITION);
        long startingOffset1 = 3L;
        KafkaConsumerRecords<String, String> mockRecords1 = getMockKafkaConsumerRecords(new PartitionGroupConfiguration(),
                false, TOPIC, PARTITION, startingOffset1, 5);
        io.vertx.kafka.client.common.TopicPartition topicPartition2 = new io.vertx.kafka.client.common.TopicPartition("topic2", 3);
        long startingOffset2 = 5L;
        KafkaConsumerRecords<String, String> mockRecords2 = getMockKafkaConsumerRecords(new PartitionGroupConfiguration(), false,
                topicPartition2.getTopic(), topicPartition2.getPartition(), startingOffset2, 5);
        io.vertx.kafka.client.common.TopicPartition topicPartition3 = new io.vertx.kafka.client.common.TopicPartition("topic2", 0);
        KafkaConsumerRecords<String, String> mockRecords3 = getMockKafkaConsumerRecords(new PartitionGroupConfiguration(), false,
                topicPartition3.getTopic(), topicPartition3.getPartition(), startingOffset2, 5);

        when(kafkaConsumer.rxPoll(eq(Duration.ZERO)))
                .thenReturn(Single.just(mockRecords1))
                .thenReturn(Single.just(mockRecords2))
                .thenReturn(Single.just(mockRecords3));

        when(kafkaConsumer.rxAssignment())
                .thenReturn(Single.just(Set.of(topicPartition1, topicPartition2, topicPartition3)));

        when(kafkaConsumer.rxCommitted(topicPartition1))
                .thenReturn(Single.just(new OffsetAndMetadata().setOffset(startingOffset1 + 1)));
        when(kafkaConsumer.rxCommitted(topicPartition2))
                .thenReturn(Single.just(new OffsetAndMetadata().setOffset(OFFSET + 1)));
        when(kafkaConsumer.rxCommitted(topicPartition3))
                .thenReturn(Single.just(new OffsetAndMetadata().setOffset(startingOffset2 - 1)));

        when(kafkaConsumer.rxSeek(eq(topicPartition2), anyLong()))
                .thenReturn(Completable.error(new Exception("Simulated error for seeking to revoked partition")));

        when(kafkaConsumer.toObservable()).thenReturn(Observable.fromIterable(List.of())); // ensure not processing
        spiedMpfKafkaConsumer.startPoll(false)
                .andThen(Completable.defer(() -> spiedMpfKafkaConsumer.resumeMessageConsumption()))
                .andThen(Completable.defer(() -> spiedMpfKafkaConsumer.pauseMessageConsumption()))
                .doOnComplete(() -> pollWhilePaused(3))
                .andThen(Completable.defer(() -> spiedMpfKafkaConsumer.resumeMessageConsumption()))
                .test()
                .awaitCount(1, () -> testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS))
                .assertResult();
        verify(kafkaConsumer, times(1)).rxSeek(eq(topicPartition1), eq(startingOffset1 + 1));
        verify(kafkaConsumer, times(1)).rxSeek(eq(topicPartition2), eq(OFFSET + 1));
        verify(kafkaConsumer, times(1)).rxSeek(eq(topicPartition3), eq(startingOffset2 - 1));
        verify(kafkaConsumer, times(3)).rxSeek(any(io.vertx.kafka.client.common.TopicPartition.class), anyLong());
        verify(kafkaConsumer, times(1)).resume();
    }

    @Test
    public void resumeWithSeekBatchProcessingTest() {
        KafkaConsumerRecords<String, String> mockKafkaRecords = getMockKafkaConsumerRecords(new PartitionGroupConfiguration());
        when(kafkaConsumer.rxPoll(Duration.ZERO)).thenReturn(Single.just(mockKafkaRecords));
        when(kafkaConsumer.toObservable()).thenReturn(Observable.fromIterable(List.of())); // ensure not processing
        spiedBatchMpfKafkaConsumer.startPoll(false)
                .andThen(Completable.defer(() -> spiedBatchMpfKafkaConsumer.resumeMessageConsumption()))
                .andThen(Completable.defer(() -> spiedBatchMpfKafkaConsumer.pauseMessageConsumption()))
                .doOnComplete(() -> pollWhilePaused(1))
                .andThen(Completable.defer(() -> spiedBatchMpfKafkaConsumer.resumeMessageConsumption()))
                .test()
                .awaitCount(1, () -> testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS))
                .assertResult();
        verify(kafkaConsumer, times(1)).rxSeek(eq(new io.vertx.kafka.client.common.TopicPartition(TOPIC, PARTITION)), eq(OFFSET));
        verify(kafkaConsumer, times(1)).resume();
    }

    /**
     * Mock triggering the periodic handler for the consumer polling while paused.
     *
     * @param numberPolls Number of times to trigger the poll handler.
     */
    private void pollWhilePaused(int numberPolls) {
        for (int pollNum = 0; pollNum < numberPolls; pollNum++) {
            pausePollingHandler.get().handle(PAUSE_POLLING_TIMER_ID);
            testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.SECONDS);
        }
    }

    private void resumeKafkaConsumer() {
        spiedMpfKafkaConsumer.init()
                .test()
                .assertResult()
                .awaitCount(1);

        spiedMpfKafkaConsumer.pauseMessageConsumption()
                .test()
                .awaitCount(1, () -> testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS))
                .assertResult();

        spiedMpfKafkaConsumer.resumeMessageConsumption()
                .test()
                .awaitCount(1, () -> testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS))
                .assertResult();
    }

    @Test
    public void testOffsetMapCalculation() throws Exception {
        KafkaConsumerRecord<String, String> kafkaConsumerRecord = new KafkaConsumerRecord<>(
                new KafkaConsumerRecordImpl<>(
                        new ConsumerRecord<>("topic-1", 1, 10, "key", "val")));
        KafkaConsumerRecord<String, String> kafkaConsumerRecord1 = new KafkaConsumerRecord<>(
                new KafkaConsumerRecordImpl<>(
                        new ConsumerRecord<>("topic-1", 1, 1, "key", "val")));
        KafkaConsumerRecord<String, String> kafkaConsumerRecord2 = new KafkaConsumerRecord<>(
                new KafkaConsumerRecordImpl<>(
                        new ConsumerRecord<>("topic-1", 1, 6, "key", "val")));
        KafkaConsumerRecord<String, String> kafkaConsumerRecord3 = new KafkaConsumerRecord<>(
                new KafkaConsumerRecordImpl<>(
                        new ConsumerRecord<>("topic-1", 2, 3, "key", "val")));
        KafkaConsumerRecord<String, String> kafkaConsumerRecord4 = new KafkaConsumerRecord<>(
                new KafkaConsumerRecordImpl<>(
                        new ConsumerRecord<>("topic-1", 2, 4, "key", "val")));
        KafkaConsumerRecord<String, String> nonAssignedTopic = new KafkaConsumerRecord<>(
                new KafkaConsumerRecordImpl<>(
                        new ConsumerRecord<>("topic-2", 2, 11, "key", "val")));
        KafkaConsumerRecord<String, String> nonAssignedPartition = new KafkaConsumerRecord<>(
                new KafkaConsumerRecordImpl<>(
                        new ConsumerRecord<>("topic-1", 3, 12, "key", "val")));
        io.vertx.kafka.client.common.TopicPartition topicPartition1 = new io.vertx.kafka.client.common.TopicPartition("topic-1", 1);
        io.vertx.kafka.client.common.TopicPartition topicPartition2 = new io.vertx.kafka.client.common.TopicPartition("topic-1", 2);
        Whitebox.invokeMethod(mpfKafkaConsumer, "assignPartitions", Set.of(topicPartition1, topicPartition2));
        Map<io.vertx.kafka.client.common.TopicPartition, OffsetAndMetadata> res =
                Whitebox.invokeMethod(mpfKafkaConsumer, "sortedOffsetMap",
                        List.of(kafkaConsumerRecord, kafkaConsumerRecord1, kafkaConsumerRecord2, kafkaConsumerRecord3,
                                kafkaConsumerRecord4, nonAssignedTopic, nonAssignedPartition));
        assertEquals(2, res.size());
        assertEquals(11, res.get(new io.vertx.kafka.client.common.TopicPartition("topic-1", 1)).getOffset());
        assertEquals(5, res.get(new io.vertx.kafka.client.common.TopicPartition("topic-1", 2)).getOffset());
    }

    @Test
    public void testVertxPollingClosedOnConsumerRecreation() {
        List<Long> expectedTimerIds = List.of(90L, 91L);
        when(vertx.setPeriodic(anyLong(), any()))
                .thenReturn(expectedTimerIds.get(0))
                .thenReturn(expectedTimerIds.get(1));
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Completable.complete());

        when(kafkaConsumerDelegate.commit(anyMap()))
                .thenThrow(new WakeupException())
                .thenReturn(Future.succeededFuture());

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        spiedMpfKafkaConsumer.stopPoll().test().awaitCount(1).assertNoErrors();
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(kafkaConsumerDelegate, times(2)).commit(anyMap());
        verify(kafkaConsumer, times(2)).rxClose();
        verify(spiedMpfKafkaConsumer, times(2)).startPoll(true);
        verify(vertx, times(2)).setPeriodic(anyLong(), any());
        verify(vertx).cancelTimer(expectedTimerIds.get(0));
        verify(vertx).cancelTimer(expectedTimerIds.get(1));
        verify(consumerRestartCounter, times(1)).increment();
    }

    @Test
    public void testConsumerRecreateOnPollingError() {
        when(controller.processConsumerRecordWithBatchProcessing(any(KafkaConsumerRecord.class), any(), any(OffsetTracker.class)))
                .thenReturn(Completable.complete());

        Observable<KafkaConsumerRecord<String, String>> consumerObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()))
                        .concatWith(Observable.error(new WakeupException()));

        when(kafkaConsumer.toObservable())
                .thenReturn(consumerObservable)
                .thenReturn(Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord())));

        assertFalse(spiedBatchMpfKafkaConsumer.isShuttingDown());

        spiedBatchMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(kafkaConsumer, times(1)).rxClose();
        verify(offsetTracker, times(1)).disableTimeBasedBatching();
        verify(spiedBatchMpfKafkaConsumer, times(2)).startPoll(true);
        verify(consumerRestartCounter, times(1)).increment();
    }

    @Test
    public void testBatchConsumerRepollOnCommitFailedException() {
        when(controller.processConsumerRecordWithBatchProcessing(any(KafkaConsumerRecord.class), any(), any(OffsetTracker.class)))
                .thenReturn(Completable.complete());
        AtomicInteger subscribeCount = new AtomicInteger(0);

        Observable<KafkaConsumerRecord<String, String>> consumerObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()))
                .concatWith(Observable.defer(() -> subscribeCount.get() < 2 ? Observable.error(new CommitFailedException())
                                : Observable.just(getMockKafkaConsumerRecord())))
                .doOnSubscribe(ign -> subscribeCount.incrementAndGet());

        when(kafkaConsumer.toObservable()).thenReturn(consumerObservable);

        assertFalse(spiedBatchMpfKafkaConsumer.isShuttingDown());

        spiedBatchMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(kafkaConsumer, times(0)).rxClose();
        verify(offsetTracker, times(0)).disableTimeBasedBatching();
        verify(spiedBatchMpfKafkaConsumer, times(1)).startPoll(true);
        verify(consumerRestartCounter, times(0)).increment();
        assertEquals(2, subscribeCount.get());
        verify(controller, times(2)).processConsumerRecordWithBatchProcessing(any(), any(MessageAdapter.class), any(OffsetTracker.class));
    }

    @Test
    public void testConsumerRepollOnCommitFailedException() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Completable.complete());

        when(kafkaConsumerDelegate.commit(anyMap()))
                .thenThrow(new CommitFailedException())
                .thenReturn(Future.succeededFuture());

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(kafkaConsumerDelegate, times(2)).commit(anyMap());
        verify(kafkaConsumer, times(0)).rxClose();
        verify(spiedMpfKafkaConsumer, times(1)).startPoll(true);
        verify(offsetTracker, times(0)).disableTimeBasedBatching();
        verify(consumerRestartCounter, times(0)).increment();
    }

    @Test
    public void testConsumerRepollOnCommitFailedFuture() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Completable.complete());
        when(kafkaConsumerDelegate.commit(anyMap()))
                .thenReturn(Future.failedFuture(new CommitFailedException()))
                .thenReturn(Future.succeededFuture());

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(kafkaConsumerDelegate, times(2)).commit(anyMap());
        verify(kafkaConsumer, times(0)).rxClose();
        verify(spiedMpfKafkaConsumer, times(1)).startPoll(true);
        verify(consumerRestartCounter, times(0)).increment();
    }

    @Test
    public void testDontRecreateConsumerIfClosed() {
        when(controller.processConsumerRecordWithBatchProcessing(any(KafkaConsumerRecord.class), any(), any(OffsetTracker.class)))
                .thenReturn(Completable.complete());
        when(messagePipeline.getConfig()).thenReturn(new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withIsBatchProcessingEnabled(true)
                .withConsumerMaxPollRecords(consumerConfig.getConsumerMaxPollRecords())
                .withConsumerPollIntervalMs(consumerConfig.getConsumerPollIntervalMs())
                .withMaxMessageProcessingTimeInMins(consumerConfig.getMaxMessageProcessingTimeInMins())
                .withMessagePipelineName(consumerConfig.getConsumerGroupName()));

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);
        verify(spiedMpfKafkaConsumer, times(1)).startPoll(true);

        when(kafkaConsumerDelegate.commit(anyMap()))
                .thenAnswer(inv -> {
                    // Mock race condition where another thread is in process of re-creating consumer.
                    Whitebox.setInternalState(spiedMpfKafkaConsumer, "isConsumerClosed", new AtomicBoolean(true));
                    throw new WakeupException();
                });

        spiedMpfKafkaConsumer.consumerCommit(List.of(getMockKafkaConsumerRecord()))
                .test()
                .assertError(WakeupException.class);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(kafkaConsumer, never()).rxClose();
        verify(spiedMpfKafkaConsumer, times(1)).startPoll(true);
        verify(consumerRestartCounter, never()).increment();

    }

    @Test
    public void testConsumerRecreateOnTimeoutException() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Completable.complete());

        when(kafkaConsumer.resume())
                .thenThrow(new TimeoutException())
                .thenReturn(kafkaConsumer);

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(kafkaConsumerDelegate, times(2)).commit(anyMap());
        verify(kafkaConsumer, times(1)).rxClose();
        verify(spiedMpfKafkaConsumer, times(2)).startPoll(true);
        verify(consumerRestartCounter, times(1)).increment();
    }

    @Test
    public void testConsumerRecreateOnSqsException() {
        when(controller.processConsumerRecord(any(), any()))
                .thenReturn(Completable.error(MPFBaseUtil.getMockS3ThrottlingException()));

        when(spiedPipelineManager.handleSqsRateLimitError(anyList()))
                .thenReturn(Completable.error(new Exception("SQS error")))
                .thenReturn(Completable.complete());

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(atomicReference, times(1)).set(eq(null));
        verify(kafkaConsumerDelegate, times(1)).commit(anyMap());
        verify(kafkaConsumer, times(1)).rxClose();
        verify(spiedMpfKafkaConsumer, times(2)).startPoll(true);
        verify(spiedPipelineManager, times(2)).handleSqsRateLimitError(anyList());
        verify(consumerRestartCounter, times(1)).increment();
        verify(commitTimer, never()).record(anyLong(), any(TimeUnit.class));

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        verify(atomicReference, times(1)).set(eq(null));
        verify(atomicReference, times(3)).getAndSet(eq(null));
        verify(commitTimer, times(1)).record(anyLong(), any(TimeUnit.class));
    }

    @Test
    public void testBatchConsumerRecreateOnSqsException() {
        when(controller.processConsumerRecordWithBatchProcessing(any(), any(), any(OffsetTracker.class)))
                .thenReturn(Completable.error(MPFBaseUtil.getMockS3ThrottlingException()));

        when(spiedPipelineManager.handleSqsRateLimitError(anyList()))
                .thenReturn(Completable.error(new Exception("SQS error")))
                .thenReturn(Completable.error(new Exception("SQS error")))
                .thenReturn(Completable.complete());

        assertFalse(spiedBatchMpfKafkaConsumer.isShuttingDown());

        spiedBatchMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(kafkaConsumer, times(2)).rxClose();
        verify(spiedBatchMpfKafkaConsumer, times(3)).startPoll(true);
        verify(spiedPipelineManager, times(3)).handleSqsRateLimitError(anyList());
        verify(offsetTracker, times(1)).setHandlers(any(), eq(Map.of()));
        verify(offsetTracker, times(1)).postMessageProcessing(any(), eq(true));
        verify(offsetTracker, times(2)).disableTimeBasedBatching();
        verify(consumerRestartCounter, times(2)).increment();
    }

    @Test
    public void testConsumerCreationFailureRecovery() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Completable.complete());

        when(mpfConfigRetriever.getKafkaBootstrapServerAddress())
                .thenReturn(Single.error(new KeyNotFoundException("bootstrapserveraddress")))
                .thenReturn(Single.just("localhost"));

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(false)
                .andThen(Completable.defer(() -> spiedMpfKafkaConsumer.resumeMessageConsumption()))
                .test()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        verify(spiedMpfKafkaConsumer, times(1)).startPoll(true);
        mockHealthCheckPolls(1);
        assertAndIncrementHealthCheckFailureCounter(1);
        verify(spiedMpfKafkaConsumer, times(2)).startPoll(true);
        verify(kafkaConsumerDelegate, times(1)).commit(anyMap());
        verify(kafkaConsumer, times(0)).rxClose();
    }

    @Test
    public void testConsumerRecreateFailureRecovery() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Completable.complete());
        when(msgPipelineManagerRegistry.isAppStartUpComplete()).thenReturn(true);
        when(kafkaConsumer.resume())
                .thenThrow(new TimeoutException())
                .thenReturn(kafkaConsumer);

        when(mpfConfigRetriever.getKafkaBootstrapServerAddress())
                .thenReturn(Single.just("localhost"))
                .thenReturn(Single.error(new KeyNotFoundException("bootstrapserveraddress")))
                .thenReturn(Single.just("localhost"));

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(false)
                .andThen(Completable.defer(() -> spiedMpfKafkaConsumer.resumeMessageConsumption()))
                .test()
                .assertResult()
                .awaitCount(1);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        verify(spiedMpfKafkaConsumer, times(2)).startPoll(true);
        mockHealthCheckPolls(2);
        verify(spiedMpfKafkaConsumer, times(2)).startPoll(true);
        mockHealthCheckPolls(1);
        assertAndIncrementHealthCheckFailureCounter(1);
        verify(kafkaConsumerDelegate, times(2)).commit(anyMap());
        verify(kafkaConsumer, times(1)).rxClose();
        verify(spiedMpfKafkaConsumer, times(3)).startPoll(true);
    }

    @Test
    public void testConsumerHealthCheckSetLivenessFalse() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Completable.complete());

        when(kafkaConsumer.resume())
                .thenThrow(new TimeoutException())
                .thenReturn(kafkaConsumer);

        when(mpfConfigRetriever.getKafkaBootstrapServerAddress())
                .thenReturn(Single.just("localhost"))
                .thenReturn(Single.error(new KeyNotFoundException("bootstrapserveraddress")));

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(false)
                .andThen(Completable.defer(() -> spiedMpfKafkaConsumer.resumeMessageConsumption()))
                .test()
                .assertResult()
                .awaitCount(1);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        verify(spiedMpfKafkaConsumer, times(2)).startPoll(true);
        mockHealthCheckPolls(2);
        verify(spiedMpfKafkaConsumer, times(2)).startPoll(true);
        mockHealthCheckPolls(6);
        assertAndIncrementHealthCheckFailureCounter(6);
        verify(kafkaConsumerDelegate, times(1)).commit(anyMap());
        verify(kafkaConsumer, times(1)).rxClose();
        verify(spiedMpfKafkaConsumer, times(7)).startPoll(true);
        verify(livenessManager, times(1))
                .setAliveStatusFalse(contains("Message consumer has failed health check"));
        // verify that if there is a poll, such as from another consumer, after liveness is set to false,
        // it doesn't execute the poll again.
        when(livenessStatus.getIsAlive()).thenReturn(false);
        mockHealthCheckPolls(1);
        assertAndIncrementHealthCheckFailureCounter(0);
    }

    @Test
    public void testConsumerHealthCheckSuccess() {
        when(kafkaConsumer.toObservable()).thenReturn(Observable.never());
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Completable.complete());
        when(msgPipelineManagerRegistry.isAppStartUpComplete()).thenReturn(false);

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(false)
                .andThen(Completable.defer(() -> spiedMpfKafkaConsumer.resumeMessageConsumption()))
                .test()
                .assertResult()
                .awaitCount(1);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        clock = Clock.offset(clock, Duration.ofSeconds(POLLING_INTERVAL_SEC * 3));
        testScheduler.advanceTimeBy(TIME_TO_SLEEP * 5, TimeUnit.MILLISECONDS);
        healthCheckHandler.get().handle(0L);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        clock = Clock.offset(clock, Duration.ofSeconds(POLLING_INTERVAL_SEC * 3));
        testScheduler.advanceTimeBy(TIME_TO_SLEEP * 5, TimeUnit.MILLISECONDS);
        healthCheckHandler.get().handle(0L);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(spiedMpfKafkaConsumer, times(1)).startPoll(true);
        assertAndIncrementHealthCheckFailureCounter(0);
        verify(kafkaConsumer, times(0)).rxClose();
        spiedMpfKafkaConsumer.stopPoll().test().awaitCount(1).assertResult();
        verify(kafkaConsumer, times(1)).rxClose();
    }

    @Test
    public void testNoRestartUntilStartupComplete() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Completable.complete());
        when(msgPipelineManagerRegistry.isAppStartUpComplete()).thenReturn(false, false, false, false, true);
        when(spiedPipelineManager.isPausedForSqsProcessing())
                .thenReturn(false);

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(false)
                .test()
                .assertResult()
                .awaitCount(1);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        mockHealthCheckPolls(4);
        verify(spiedMpfKafkaConsumer, times(0)).startPoll(true);
        assertAndIncrementHealthCheckFailureCounter(0);
        mockHealthCheckPolls(1);
        verify(spiedMpfKafkaConsumer, times(1)).startPoll(true);
        assertAndIncrementHealthCheckFailureCounter(1);
        verify(kafkaConsumer, times(0)).rxClose();
        spiedMpfKafkaConsumer.stopPoll().test().awaitCount(1).assertResult();
        verify(kafkaConsumer, times(1)).rxClose();
    }

    @Test
    public void testNoRestartUntilSqsBackOffComplete() {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Completable.complete());
        when(spiedPipelineManager.isPausedForSqsProcessing())
                .thenReturn(true, true, true, true, false);

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(false)
                .test()
                .assertResult()
                .awaitCount(1);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        mockHealthCheckPolls(4);
        verify(spiedMpfKafkaConsumer, times(0)).startPoll(true);
        assertAndIncrementHealthCheckFailureCounter(0);
        mockHealthCheckPolls(1);
        verify(spiedMpfKafkaConsumer, times(1)).startPoll(true);
        assertAndIncrementHealthCheckFailureCounter(1);
        verify(kafkaConsumer, times(0)).rxClose();
        spiedMpfKafkaConsumer.stopPoll().test().awaitCount(1).assertResult();
        verify(kafkaConsumer, times(1)).rxClose();
    }

    @Test
    public void testConsumerReBalancing() throws Exception {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any())).thenReturn(Completable.complete());

        when(kafkaConsumerDelegate.commit(anyMap()))
                .thenReturn(Future.succeededFuture());

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());
        io.vertx.kafka.client.common.TopicPartition topicPartition = new io.vertx.kafka.client.common.TopicPartition("topic", 0);
        Whitebox.invokeMethod(spiedMpfKafkaConsumer, "revokePartitions", Set.of(topicPartition));

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(kafkaConsumerDelegate, never()).commit(anyMap());
        verify(controller, never()).processConsumerRecord(any(KafkaConsumerRecord.class), any());
        verify(kafkaConsumer, never()).rxClose();
        verify(spiedMpfKafkaConsumer, times(1)).startPoll(true);
    }

    @Test
    public void testConsumerReBalancingAfterProcessing() throws Exception {
        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any()))
                .thenAnswer(invocationOnMock -> {
                    partitionsRevokedCapture.getValue().handle(Set.of());
                    return Completable.complete().doOnComplete(() -> {
                        io.vertx.kafka.client.common.TopicPartition topicPartition = new io.vertx.kafka.client.common.TopicPartition("topic", 0);
                        Whitebox.invokeMethod(spiedMpfKafkaConsumer, "revokePartitions", Set.of(topicPartition));
                    });
                });

        when(kafkaConsumerDelegate.commit(anyMap()))
                .thenReturn(Future.succeededFuture());

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(kafkaConsumerDelegate, never()).commit(anyMap());
        verify(controller, times(1)).processConsumerRecord(any(KafkaConsumerRecord.class), any());
        verify(kafkaConsumer, never()).rxClose();
        verify(spiedMpfKafkaConsumer, times(1)).startPoll(true);
        PowerMockito.verifyPrivate(spiedMpfKafkaConsumer, times(1)).invoke("pollWithoutBatchProcessing");
    }

    @Test
    public void testConsumerReBalancingAfterProcessingSuccess() throws Exception {
        doAnswer(invocationOnMock -> {
            partitionsRevokedCapture.getValue().handle(Set.of());
            return Completable.complete();
        }).when(controller).processConsumerRecord(any(KafkaConsumerRecord.class), any());

        when(kafkaConsumerDelegate.commit(anyMap()))
                .thenReturn(Future.succeededFuture());

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(kafkaConsumerDelegate, times(1)).commit(anyMap());
        verify(controller, times(1)).processConsumerRecord(any(KafkaConsumerRecord.class), any());
        verify(kafkaConsumer, never()).rxClose();
        verify(spiedMpfKafkaConsumer, times(1)).startPoll(true);
        PowerMockito.verifyPrivate(spiedMpfKafkaConsumer, times(1)).invoke("pollWithoutBatchProcessing");
    }

    @Test
    public void testConsumerReBalancingBatchProcessing() throws Exception {
        when(controller.processConsumerRecordWithBatchProcessing(any(KafkaConsumerRecord.class), any(), any(OffsetTracker.class)))
                .thenReturn(Completable.complete());

        when(kafkaConsumer.toObservable())
                .thenReturn(Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord())))
                .thenReturn(Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord())));

        assertFalse(spiedBatchMpfKafkaConsumer.isShuttingDown());

        io.vertx.kafka.client.common.TopicPartition topicPartition = new io.vertx.kafka.client.common.TopicPartition("topic", 0);
        Whitebox.invokeMethod(spiedBatchMpfKafkaConsumer, "revokePartitions", Set.of(topicPartition));

        spiedBatchMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(kafkaConsumer, never()).rxClose();
        verify(offsetTracker, never()).disableTimeBasedBatching();
        verify(spiedBatchMpfKafkaConsumer, times(1)).startPoll(true);
    }

    @Test
    public void testConsumerRebalancingFailure() throws Exception {
        when(spiedMpfKafkaConsumer.processRecords(anyList(), anyInt()))
                .thenReturn(Single.error(new MPFReBalancingInProgressException("Errrrror")))
                .thenReturn(Single.error(new MPFReBalancingInProgressException("err")))
                .thenReturn(Single.just(List.of()));

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(kafkaConsumer, never()).rxClose();
        verify(contextLogger, never()).warn(eq(KAFKA_CONSUMER_RE_BALANCING_WARNING_LOG));
        verify(contextLogger, times(2)).warn(eq("Error encountered while consuming messages"), any(MPFReBalancingInProgressException.class));
        verify(offsetTracker,never()).disableTimeBasedBatching();
        PowerMockito.verifyPrivate(spiedMpfKafkaConsumer, times(3)).invoke("pollWithoutBatchProcessing");
        verify(spiedMpfKafkaConsumer, times(1)).startPoll(true);
    }

    @Test
    public void testConsumerReBalancingBatchProcessingReBalancingFailure() throws Exception {
        when(spiedBatchMpfKafkaConsumer.processRecords(anyList(), anyInt()))
                .thenReturn(Single.error(new MPFReBalancingInProgressException("Errrrror")))
                .thenReturn(Single.error(new MPFReBalancingInProgressException("err")))
                .thenReturn(Single.just(List.of()));

        assertFalse(spiedBatchMpfKafkaConsumer.isShuttingDown());

        spiedBatchMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(kafkaConsumer, never()).rxClose();
        verify(contextLogger, never()).warn(eq(KAFKA_CONSUMER_RE_BALANCING_WARNING_LOG));
        verify(contextLogger, times(2)).warn(eq("Error encountered while consuming messages"), any(MPFReBalancingInProgressException.class));
        verify(offsetTracker,never()).disableTimeBasedBatching();
        PowerMockito.verifyPrivate(spiedBatchMpfKafkaConsumer, times(3)).invoke("pollWithBatchProcessing");
        verify(spiedBatchMpfKafkaConsumer, times(1)).startPoll(true);
    }

    /**
     * Mock a poll of the consumer health check
     *
     * @param numPolls Number of polls to mock
     */
    private void mockHealthCheckPolls(int numPolls) {
        for(int poll = 0; poll < numPolls; poll++) {
            clock = Clock.offset(clock, Duration.ofSeconds(POLLING_INTERVAL_SEC));
            healthCheckHandler.get().handle(0L);
            testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);
        }
    }

    private void assertAndIncrementHealthCheckFailureCounter(int numFailures) {
        assertEquals(numHealthCheckFailures.addAndGet(numFailures), DefaultMetricRegistry.instance(moduleContext)
                .counter(MPFKafkaConsumer.class, MPF_CONSUMER_HEALTH_CHECK_FAILURE_COUNT).count(), 0.0);
    }

    @Test
    public void throttleSuccessTest() {
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable2 = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        when(kafkaConsumer.toObservable()).thenReturn(Observable.merge(consumerRecordObservable, consumerRecordObservable2));
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(Math.round(Runtime.getRuntime().maxMemory() * 0.2));
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any()))
                // First iteration one is let through, one is not
                .thenReturn(false)
                .thenReturn(true)
                // Second iteration, remaining record is not let through
                .thenReturn(false)
                // Final iteration record is let through
                .thenReturn(true);

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class))).thenReturn(Completable.complete());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(msgPipelineManagerRegistry, times(4)).checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any());
        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume();
        verify(kafkaConsumer, atLeastOnce()).pause();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(controller, times(2)).processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
        verify(kafkaConsumer, never()).rxCommit();
    }

    /**
     * Ensure that the throttling respects the configured maxWaitCycles setting which is set to 6 in the above
     * beforeEach section.
     */
    @Test
    public void throttleSuccessTest_MaxWaitCycles() {
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable2 = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable3 = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        when(kafkaConsumer.toObservable())
                .thenReturn(Observable.merge(consumerRecordObservable, consumerRecordObservable2, consumerRecordObservable3))
                .thenReturn(Observable.fromIterable(new ArrayList<>()));
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(Math.round(Runtime.getRuntime().maxMemory() * 0.2));
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any()))
                // First iteration one out of three is let through, one is not
                .thenReturn(false, true, false)
                // waitCycle == 1
                // Second iteration, one out of 2 remaining records is let through
                .thenReturn(true, false)
                // waitCycle == 2
                // Iterations 3-7 remaining record is not let through
                .thenReturn(false, false, false, false, false);
                // waitCycle == 6


        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class))).thenReturn(Completable.complete());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(msgPipelineManagerRegistry, times(10)).checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any());
        verify(kafkaConsumer, times(2)).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume();
        verify(kafkaConsumer, atLeastOnce()).pause();
        verify(kafkaConsumer, times(2)).rxSubscribe(anySet());
        verify(controller, times(2)).processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
        verify(kafkaConsumer, never()).rxCommit();
    }

    @Test
    public void throttleWaitCyclesExceededTest() {
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable2 = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        when(kafkaConsumer.toObservable()).thenReturn(Observable.merge(consumerRecordObservable, consumerRecordObservable2))
                .thenReturn(Observable.empty());
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(Math.round(Runtime.getRuntime().maxMemory() * 0.2));
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any())).thenReturn(false);

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class))).thenReturn(Completable.complete());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(msgPipelineManagerRegistry, times(10)).checkAndUpdateSize(anyLong(), anyString(),
                any(ContextLogger.class), any());
        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume();
        verify(kafkaConsumer, atLeastOnce()).pause();
        verify(kafkaConsumer, times(2)).rxSubscribe(anySet());
        verify(controller, never()).processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
        verify(kafkaConsumer, never()).rxCommit();
    }

    @Test
    public void throttleMessageTooBigForAllocationTest() {
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        when(kafkaConsumer.toObservable()).thenReturn(consumerRecordObservable)
                .thenReturn(Observable.empty());
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(1L);
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any())).thenReturn(false);

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class))).thenReturn(Completable.complete());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(msgPipelineManagerRegistry, times(1)).checkAndUpdateSize(anyLong(), anyString(),
                any(ContextLogger.class), any());
        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume();
        verify(kafkaConsumer, atLeastOnce()).pause();
        verify(kafkaConsumer, times(2)).rxSubscribe(anySet());
        verify(controller, never()).processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
        verify(kafkaConsumer, never()).rxCommit();
    }

    @Test
    public void throttleOptOutAllPgs() {
        when(messagePipeline.getPartitionGroupOptOutsForTopic(anyString())).thenReturn(Optional.of(new HashSet<>()));
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable2 = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        when(kafkaConsumer.toObservable()).thenReturn(Observable.merge(consumerRecordObservable, consumerRecordObservable2));

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class))).thenReturn(Completable.complete());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(msgPipelineManagerRegistry, never()).checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any());
        // one for batch consumer and one for non-batch consumer
        verify(msgPipelineManagerRegistry, times(2)).getMaxConfiguredMemory();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(controller, times(2)).processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
    }

    @Test
    public void throttleOptOutPgExists() {
        // one for batch consumer and one for non-batch consumer
        verify(msgPipelineManagerRegistry, times(2)).getMaxConfiguredMemory();

        Set<String> optOuts = new HashSet<>();
        optOuts.add("PG1");
        when(messagePipeline.getPartitionGroupOptOutsForTopic(anyString())).thenReturn(Optional.of(optOuts));
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() ->
                Observable.just(getMockKafkaConsumerRecord(new PartitionGroupConfiguration().withPartitionGroupName("PG1"))));
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable2 = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        when(kafkaConsumer.toObservable()).thenReturn(Observable.merge(consumerRecordObservable, consumerRecordObservable2));

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class))).thenReturn(Completable.complete());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(msgPipelineManagerRegistry, times(1)).checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any());
        // one for batch consumer and one for non-batch consumer
        verify(msgPipelineManagerRegistry, times(2)).getMaxConfiguredMemory();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(controller, times(2)).processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
    }

    @Test
    public void throttleOptOutDefaultGroup() {
        Set<String> optOuts = new HashSet<>();
        optOuts.add(DEFAULT_PARTITION_GROUP);
        when(messagePipeline.getPartitionGroupOptOutsForTopic(anyString())).thenReturn(Optional.of(optOuts));
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() ->
                Observable.just(getMockKafkaConsumerRecord(new PartitionGroupConfiguration().withPartitionGroupName("PG1"))));
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable2 = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        when(kafkaConsumer.toObservable()).thenReturn(Observable.merge(consumerRecordObservable, consumerRecordObservable2));

        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class))).thenReturn(Completable.complete());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        // First record with PG1 will be throttled, second record without group specified will be because default group is opted out
        verify(msgPipelineManagerRegistry, times(1)).checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any());
        // One for batch consumer and one for non-batch
        verify(msgPipelineManagerRegistry, times(2)).getMaxConfiguredMemory();
        verify(kafkaConsumer, atLeastOnce()).toObservable();
        verify(kafkaConsumer, atLeastOnce()).resume();
        verify(kafkaConsumer, atLeastOnce()).pause();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(controller, times(2)).processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
        verify(kafkaConsumer, never()).rxCommit();
    }

    @Test
    public void incrementConsumerPartitionCounter() {
        Counter counter = mock(Counter.class);
        DefaultMetricRegistry metricRegistry = mock(DefaultMetricRegistry.class);
        when(metricRegistry.counter(any(Class.class), anyString(), anyList())).thenReturn(counter);
        when(metricRegistry.timer(any(Class.class), anyString(), anyList())).thenReturn(messageIdleTimer);
        Whitebox.setInternalState(spiedMpfKafkaConsumer, "defaultMetricRegistry", metricRegistry);
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        when(kafkaConsumer.toObservable()).thenReturn(consumerRecordObservable);
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(Math.round(Runtime.getRuntime().maxMemory() * 0.2));
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any()))
                .thenReturn(true);

        DistributionSummary summary = mock(DistributionSummary.class);
        doNothing().when(summary).record(anyDouble());
        doReturn(summary).when(metricRegistry).summary(eq(MPFKafkaConsumer.class.getName()), eq(MESSAGE_FILE_SIZE_SUMMARY), anyDouble(), anyBoolean(),
                anyList());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class))).thenReturn(Completable.complete());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(metricRegistry).counter(eq(MPFKafkaConsumer.class), eq(MESSAGE_CONSUMER_PARTITION_COUNTER), eq(List.of(
                Pair.of(MESSAGE_CONSUMER_GROUP_NAME_TAG, "ConsumerGroupName"),
                Pair.of(MESSAGE_TOPIC_NAME_TAG, TOPIC),
                Pair.of(MESSAGE_PARTITION_GROUP_NAME_TAG, DEFAULT_PARTITION_GROUP),
                Pair.of(MESSAGE_PARTITION_NUMBER_TAG, String.valueOf(0)))));
        verify(counter).increment();
    }

    @Test
    public void incrementConsumerPartitionCounterNullPartitionGroup() {
        Counter counter = mock(Counter.class);
        DefaultMetricRegistry metricRegistry = mock(DefaultMetricRegistry.class);
        when(metricRegistry.counter(any(Class.class), anyString(), anyList())).thenReturn(counter);
        when(metricRegistry.timer(any(Class.class), anyString(), anyList())).thenReturn(messageIdleTimer);
        Whitebox.setInternalState(spiedMpfKafkaConsumer, "defaultMetricRegistry", metricRegistry);
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() ->
                Observable.just(getMockKafkaConsumerRecords(null, false).recordAt(0)));
        when(kafkaConsumer.toObservable()).thenReturn(consumerRecordObservable);
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(Math.round(Runtime.getRuntime().maxMemory() * 0.2));
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any()))
                .thenReturn(true);

        DistributionSummary summary = mock(DistributionSummary.class);
        doNothing().when(summary).record(anyDouble());
        doReturn(summary).when(metricRegistry).summary(eq(MPFKafkaConsumer.class.getName()), eq(MESSAGE_FILE_SIZE_SUMMARY), anyDouble(), anyBoolean(),
                anyList());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class))).thenReturn(Completable.complete());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(metricRegistry).counter(eq(MPFKafkaConsumer.class), eq(MESSAGE_CONSUMER_PARTITION_COUNTER), eq(List.of(
                Pair.of(MESSAGE_CONSUMER_GROUP_NAME_TAG, "ConsumerGroupName"),
                Pair.of(MESSAGE_TOPIC_NAME_TAG, TOPIC),
                Pair.of(MESSAGE_PARTITION_GROUP_NAME_TAG, "null"),
                Pair.of(MESSAGE_PARTITION_NUMBER_TAG, String.valueOf(0)))));
        verify(counter).increment();
    }

    @Test
    public void messageIdleTimerRecord() {
        DefaultMetricRegistry metricRegistry = mock(DefaultMetricRegistry.class);
        when(metricRegistry.counter(any(Class.class), anyString(), anyList())).thenReturn(mock(Counter.class));
        when(metricRegistry.timer(any(Class.class), anyString(), anyList())).thenReturn(messageIdleTimer);
        Whitebox.setInternalState(spiedMpfKafkaConsumer, "defaultMetricRegistry", metricRegistry);
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() ->
                Observable.just(getMockKafkaConsumerRecord(new PartitionGroupConfiguration()
                        .withPartitionGroupName("TestPartitionGroup"))));
        when(kafkaConsumer.toObservable()).thenReturn(consumerRecordObservable);
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(Math.round(Runtime.getRuntime().maxMemory() * 0.2));
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any()))
                .thenReturn(true);

        DistributionSummary summary = mock(DistributionSummary.class);
        doNothing().when(summary).record(anyDouble());
        doReturn(summary).when(metricRegistry).summary(eq(MPFKafkaConsumer.class.getName()), eq(MESSAGE_FILE_SIZE_SUMMARY), anyDouble(), anyBoolean(),
                anyList());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class))).thenReturn(Completable.complete());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(metricRegistry).timer(eq(MPFKafkaConsumer.class), eq(MESSAGE_IDLE_TIMER), eq(List.of(
                Pair.of(MESSAGE_CONSUMER_GROUP_NAME_TAG, "ConsumerGroupName"),
                Pair.of(MESSAGE_TOPIC_NAME_TAG, TOPIC),
                Pair.of(MESSAGE_PARTITION_GROUP_NAME_TAG, "TestPartitionGroup"))));
        verify(messageIdleTimer).record(anyLong(), any(TimeUnit.class));
    }

    @Test
    public void messageIdleTimerRecordNullPG() {
        DefaultMetricRegistry metricRegistry = mock(DefaultMetricRegistry.class);
        when(metricRegistry.counter(any(Class.class), anyString(), anyList())).thenReturn(mock(Counter.class));
        when(metricRegistry.timer(any(Class.class), anyString(), anyList())).thenReturn(messageIdleTimer);
        Whitebox.setInternalState(spiedMpfKafkaConsumer, "defaultMetricRegistry", metricRegistry);
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() ->
                Observable.just(getMockKafkaConsumerRecord(new PartitionGroupConfiguration()
                        .withPartitionGroupName(null))));
        when(kafkaConsumer.toObservable()).thenReturn(consumerRecordObservable);
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(Math.round(Runtime.getRuntime().maxMemory() * 0.2));
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any()))
                .thenReturn(true);

        DistributionSummary summary = mock(DistributionSummary.class);
        doNothing().when(summary).record(anyDouble());
        doReturn(summary).when(metricRegistry).summary(eq(MPFKafkaConsumer.class.getName()), eq(MESSAGE_FILE_SIZE_SUMMARY), anyDouble(), anyBoolean(),
                anyList());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class))).thenReturn(Completable.complete());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);

        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        verify(metricRegistry).timer(eq(MPFKafkaConsumer.class), eq(MESSAGE_IDLE_TIMER), eq(List.of(
                Pair.of(MESSAGE_CONSUMER_GROUP_NAME_TAG, "ConsumerGroupName"),
                Pair.of(MESSAGE_TOPIC_NAME_TAG, TOPIC),
                Pair.of(MESSAGE_PARTITION_GROUP_NAME_TAG, DEFAULT_PARTITION_GROUP))));
        verify(messageIdleTimer).record(anyLong(), any(TimeUnit.class));
    }

    @Test
    public void sendSqsMessageSuccessTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable =
                Observable.defer(() -> Observable.fromIterable(List.of(getMockKafkaConsumerRecord(),
                        getMockKafkaConsumerRecord(), getMockKafkaConsumerRecord())));
        when(kafkaConsumer.toObservable()).thenReturn(consumerRecordObservable);

        when(controller.processConsumerRecord(any(), any()))
                .thenReturn(Completable.error(MPFBaseUtil.getMockS3ThrottlingException()))
                .thenReturn(Completable.error(new Exception("Any escaped exception")))
                .thenReturn(Completable.complete());

        spiedMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        ArgumentCaptor<List<KafkaConsumerRecord<String, String>>> listCaptor = ArgumentCaptor.forClass(List.class);

        verify(kafkaConsumerDelegate, times(1)).commit(anyMap());
        verify(kafkaConsumer, times(0)).rxClose();
        verify(spiedMpfKafkaConsumer, times(1)).startPoll(true);
        verify(spiedPipelineManager, times(1)).handleSqsRateLimitError(listCaptor.capture());
        assertEquals(1, listCaptor.getAllValues().size());
        assertEquals(2, listCaptor.getValue().size());
    }

    @Test
    public void sendSqsMessageSuccessBatchProcessingTest() {
        assertFalse(spiedBatchMpfKafkaConsumer.isShuttingDown());
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable =
                Observable.defer(() -> Observable.fromIterable(List.of(getMockKafkaConsumerRecord(),
                        getMockKafkaConsumerRecord(), getMockKafkaConsumerRecord())));
        when(kafkaConsumer.toObservable()).thenReturn(consumerRecordObservable);

        when(controller.processConsumerRecordWithBatchProcessing(any(), any(MessageAdapter.class),
                any(OffsetTracker.class)))
                .thenReturn(Completable.error(MPFBaseUtil.getMockS3ThrottlingException()))
                .thenReturn(Completable.error(new Exception("Any escaped exception")))
                .thenReturn(Completable.complete());

        spiedBatchMpfKafkaConsumer.startPoll(true)
                .test()
                .assertResult()
                .awaitCount(1);
        testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS);

        ArgumentCaptor<List<KafkaConsumerRecord<String, String>>> listCaptor = ArgumentCaptor.forClass(List.class);

        verify(kafkaConsumer, times(0)).rxClose();
        verify(spiedBatchMpfKafkaConsumer, times(1)).startPoll(true);
        verify(spiedPipelineManager, times(1)).handleSqsRateLimitError(listCaptor.capture());
        assertEquals(1, listCaptor.getAllValues().size());
        assertEquals(2, listCaptor.getValue().size());

        // Post processing for successful message is done in controller
        verify(offsetTracker, times(2)).setHandlers(any(), eq(Map.of()));
        verify(offsetTracker, times(2)).postMessageProcessing(any(), eq(true));
    }

    @Test
    public void processSqsMessageSuccessTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class)))
                .thenReturn(Completable.complete())
                .thenReturn(Completable.complete());

        spiedMpfKafkaConsumer.processSqsMessages(List.of(createMockKafkaConsumerRecord(), createMockKafkaConsumerRecord()))
                .doOnError(err -> System.out.println("Error"))
                .doOnSuccess(x -> System.out.println(Json.encode(x)))
                .test()
                .awaitCount(2, () -> testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS), 1000)
                .assertValue(processedRecords -> processedRecords.stream()
                        .noneMatch(record -> Arrays.stream(record.getDelegate().record().headers().toArray())
                                .anyMatch(header -> S3_EXCEPTION_ENCOUNTERED_HEADER.equals(header.key()))));

        verify(controller, times(2)).processConsumerRecord(any(), any());
        verify(kafkaConsumer, never()).toObservable();
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, never()).pause();
        verify(kafkaConsumer, never()).rxSubscribe(anySet());
    }

    @Test
    public void processSqsMessageS3ErrorTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class)))
                .thenReturn(Completable.error(getMockS3ThrottlingException()));

        spiedMpfKafkaConsumer.processSqsMessages(List.of(createMockKafkaConsumerRecord(), createMockKafkaConsumerRecord()))
                .test()
                .awaitCount(2, () ->  testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS) , 1000)
                .assertNoErrors()
                .assertValue(processedRecords -> processedRecords.stream()
                        .allMatch(record -> Arrays.stream(record.getDelegate().record().headers().toArray())
                                .anyMatch(header -> S3_EXCEPTION_ENCOUNTERED_HEADER.equals(header.key()))));
        verify(controller, times(2)).processConsumerRecord(any(), any());
        verify(kafkaConsumer, never()).toObservable();
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, never()).pause();
        verify(kafkaConsumer, never()).rxSubscribe(anySet());
    }

    @Test
    public void processSqsMessageThrottlingErrorTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(1L);
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any())).thenReturn(false);

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class)))
                .thenReturn(Completable.complete())
                .thenReturn(Completable.complete());

        spiedMpfKafkaConsumer.processSqsMessages(List.of(createMockKafkaConsumerRecord(), createMockKafkaConsumerRecord()))
                .doOnError(err -> System.out.println("Error"))
                .doOnSuccess(x -> System.out.println(Json.encode(x)))
                .test()
                .awaitCount(2, () ->  testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS) , 1000)
                .assertNoErrors()
                .assertValue(processedRecords -> processedRecords.stream()
                        .allMatch(record -> Arrays.stream(record.getDelegate().record().headers().toArray())
                                .anyMatch(header -> SQS_THROTTLING_ERROR_ENCOUNTERED_HEADER.equals(header.key()))));
        verify(kafkaConsumer, never()).toObservable();
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, never()).pause();
        verify(kafkaConsumer, never()).rxSubscribe(anySet());
    }

    @Test
    public void batchProcessSqsMessageThrottlingErrorTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(1L);
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any())).thenReturn(false);

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class)))
                .thenReturn(Completable.complete())
                .thenReturn(Completable.complete());

        spiedBatchMpfKafkaConsumer.processSqsMessages(List.of(createMockKafkaConsumerRecord(), createMockKafkaConsumerRecord()))
                .test()
                .awaitCount(2, () ->  testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS) , 1000)
                .assertNoErrors()
                .assertValue(processedRecords -> processedRecords.size() == 0);
        verify(kafkaConsumer, never()).toObservable();
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, never()).pause();
        verify(kafkaConsumer, never()).rxSubscribe(anySet());
    }

    private KafkaConsumerRecord<String, String> createMockKafkaConsumerRecord() {
        long offset = 11;
        String encodedMessage = com.tracelink.dnp.utils.parser.Json.encode(createMockDeciderMessage(contextLogger)).get();
        TopicPartition topicPartition = new TopicPartition(TOPIC, PARTITION);
        long timestamp = MessageUtils.getTimeNow();
        TimestampType timestampType = TimestampType.CREATE_TIME;
        long checksum = -1;
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(TOPIC, PARTITION, offset, timestamp,
                timestampType, checksum, KEY.length(), encodedMessage.length(), KEY, encodedMessage);
        consumerRecord.headers().add(RECEIVE_COUNT_HEADER, "1".getBytes(StandardCharsets.UTF_8));
        Map<TopicPartition, List<ConsumerRecord<String, String>>> consumerRecordsMap = new HashMap<>();
        consumerRecordsMap.put(topicPartition, List.of(consumerRecord));
        ConsumerRecords<String, String> consumerRecords = new ConsumerRecords<>(consumerRecordsMap);
        io.vertx.kafka.client.consumer.KafkaConsumerRecords<String, String> records =
                new KafkaConsumerRecordsImpl<>(consumerRecords);
        return new KafkaConsumerRecords<String, String>(records).recordAt(0);
    }

    @Test
    public void batchProcessSqsMessageSuccessTest() {
        assertFalse(spiedBatchMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecordWithBatchProcessing(any(), any(MessageAdapter.class),
                any(OffsetTracker.class)))
                .thenReturn(Completable.complete());

        spiedBatchMpfKafkaConsumer.processSqsMessages(List.of(getMockKafkaConsumerRecordWithSqsHeadersV2(),
                getMockKafkaConsumerRecordWithSqsHeadersV2()))
                .test()
                .awaitCount(1, () ->  testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS) , 1000)
                .assertNoErrors()
                .assertValue(processedRecords -> processedRecords.size() == 0);

        verify(controller, times(2)).processConsumerRecordWithBatchProcessing(any(),
                any(MessageAdapter.class), any(OffsetTracker.class));
        verify(kafkaConsumer, never()).toObservable();
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, never()).pause();
        verify(kafkaConsumer, never()).rxSubscribe(anySet());
        verify(kafkaConsumerDelegate, never()).commit(anyMap());
        verify(offsetTracker, times(2)).appendRecord(any());
        // Success post-processing done in controller
        verify(offsetTracker, times(0)).postMessageProcessing(any(), eq(true));
    }

    @Test
    public void batchProcessSqsMessageS3ErrorTest() {
        assertFalse(spiedBatchMpfKafkaConsumer.isShuttingDown());

        when(controller.processConsumerRecordWithBatchProcessing(any(KafkaConsumerRecord.class),
                any(MessageAdapter.class), any(OffsetTracker.class)))
                .thenReturn(Completable.error(getMockS3ThrottlingException()));

        spiedBatchMpfKafkaConsumer.processSqsMessages(List.of(getMockKafkaConsumerRecordWithSqsHeadersV2(),
                getMockKafkaConsumerRecordWithSqsHeadersV2()))
                .test()
                .awaitCount(1, () ->  testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS) , 1000)
                .assertNoErrors()
                .assertValue(processedRecords -> processedRecords.stream()
                        .allMatch(record -> Arrays.stream(record.getDelegate().record().headers().toArray())
                                .anyMatch(header -> S3_EXCEPTION_ENCOUNTERED_HEADER.equals(header.key()))))
                .assertValue(processedRecords -> processedRecords.size() == 2);


        verify(controller, times(2)).processConsumerRecordWithBatchProcessing(any(),
                any(MessageAdapter.class), any(OffsetTracker.class));
        verify(kafkaConsumer, never()).toObservable();
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, never()).pause();
        verify(kafkaConsumer, never()).rxSubscribe(anySet());
        verify(kafkaConsumerDelegate, never()).commit(anyMap());
        verify(offsetTracker, times(2)).appendRecord(any());
        verify(offsetTracker, times(2)).postMessageProcessing(any(), eq(true));
    }

    @Test
    public void processSqsMessageErrorTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());
        when(spiedPipelineManager.isPausedForStartup()).thenReturn(false);

        long offset = 11;
        String encodedMessage = com.tracelink.dnp.utils.parser.Json.encode(createMockDeciderMessage(contextLogger)).get();
        TopicPartition topicPartition = new TopicPartition(TOPIC, PARTITION);
        long timestamp = MessageUtils.getTimeNow();
        TimestampType timestampType = TimestampType.CREATE_TIME;
        long checksum = -1;
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(TOPIC, PARTITION, offset, timestamp,
                timestampType, checksum, KEY.length(), encodedMessage.length(), KEY, encodedMessage);
        Map<TopicPartition, List<ConsumerRecord<String, String>>> consumerRecordsMap = new HashMap<>();
        consumerRecordsMap.put(topicPartition, List.of(consumerRecord));
        ConsumerRecords<String, String> consumerRecords = new ConsumerRecords<>(consumerRecordsMap);
        io.vertx.kafka.client.consumer.KafkaConsumerRecords<String, String> records =
                new KafkaConsumerRecordsImpl<>(consumerRecords);
        KafkaConsumerRecord<String, String> mockKafkaConsumerRecord =
                new KafkaConsumerRecords<String, String>(records).recordAt(0);

        when(spiedMpfKafkaConsumer.processRecords(anyList(), anyInt()))
                .thenReturn(Single.error(S3Exception.builder().build()));

        spiedMpfKafkaConsumer.processSqsMessages(new ArrayList<>(Arrays.asList(mockKafkaConsumerRecord)))
                .doOnError(err -> System.out.println("Error"))
                .doOnSuccess(x -> System.out.println(Json.encode(x)))
                .test()
                .awaitCount(1, () ->  testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS) , 1000)
                .assertNoErrors()
                .assertValue(processedRecords -> processedRecords.stream()
                        .allMatch(record -> Arrays.stream(record.getDelegate().record().headers().toArray())
                                .anyMatch(header -> SQS_PROCESSING_EXCEPTION_ENCOUNTERED_HEADER.equals(header.key()))));


        verify(controller, never()).processConsumerRecord(any(), any());
        verify(kafkaConsumer, never()).toObservable();
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, never()).pause();
        verify(kafkaConsumer, never()).rxSubscribe(anySet());
    }

    @Test
    public void processSqsMessageTooBigForAllocationErrorTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());

        when(spiedPipelineManager.isPausedForStartup()).thenReturn(false);
        long offset = 11;
        String encodedMessage = com.tracelink.dnp.utils.parser.Json.encode(createMockDeciderMessage(contextLogger)).get();
        TopicPartition topicPartition = new TopicPartition(TOPIC, PARTITION);
        long timestamp = MessageUtils.getTimeNow();
        TimestampType timestampType = TimestampType.CREATE_TIME;
        long checksum = -1;
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(TOPIC, PARTITION, offset, timestamp,
                timestampType, checksum, KEY.length(), encodedMessage.length(), KEY, encodedMessage);
        Map<TopicPartition, List<ConsumerRecord<String, String>>> consumerRecordsMap = new HashMap<>();
        consumerRecordsMap.put(topicPartition, List.of(consumerRecord));
        ConsumerRecords<String, String> consumerRecords = new ConsumerRecords<>(consumerRecordsMap);
        io.vertx.kafka.client.consumer.KafkaConsumerRecords<String, String> records =
                new KafkaConsumerRecordsImpl<>(consumerRecords);
        KafkaConsumerRecord<String, String> mockKafkaConsumerRecord =
                new KafkaConsumerRecords<String, String>(records).recordAt(0);

        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        when(kafkaConsumer.toObservable()).thenReturn(consumerRecordObservable)
                .thenReturn(Observable.empty());
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(1L);
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any())).thenReturn(false);

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class)))
                .thenReturn(Completable.complete());

        spiedMpfKafkaConsumer.processSqsMessages(new ArrayList<>(Arrays.asList(mockKafkaConsumerRecord)))
                .doOnError(err -> System.out.println("Error"))
                .doOnSuccess(x -> System.out.println(Json.encode(x)))
                .test()
                .awaitCount(1, () ->  testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS) , 1000)
                .assertNoErrors();


        verify(controller, never()).processConsumerRecord(any(), any());
        verify(mpfSqsClient, times(1)).sendMessageBatchToSqs(any(), anyBoolean());
        verify(kafkaConsumer, never()).toObservable();
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, never()).pause();
        verify(kafkaConsumer, never()).rxSubscribe(anySet());
    }

    @Test
    public void processSqsMessageWaitCyclesErrorTest() {
        assertFalse(spiedMpfKafkaConsumer.isShuttingDown());
        when(spiedPipelineManager.isPausedForStartup()).thenReturn(false);


        long offset = 11;
        String encodedMessage = com.tracelink.dnp.utils.parser.Json.encode(createMockDeciderMessage(contextLogger)).get();
        TopicPartition topicPartition = new TopicPartition(TOPIC, PARTITION);
        long timestamp = MessageUtils.getTimeNow();
        TimestampType timestampType = TimestampType.CREATE_TIME;
        long checksum = -1;
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(TOPIC, PARTITION, offset, timestamp,
                timestampType, checksum, KEY.length(), encodedMessage.length(), KEY, encodedMessage);
        Map<TopicPartition, List<ConsumerRecord<String, String>>> consumerRecordsMap = new HashMap<>();
        consumerRecordsMap.put(topicPartition, List.of(consumerRecord));
        ConsumerRecords<String, String> consumerRecords = new ConsumerRecords<>(consumerRecordsMap);
        io.vertx.kafka.client.consumer.KafkaConsumerRecords<String, String> records =
                new KafkaConsumerRecordsImpl<>(consumerRecords);
        KafkaConsumerRecord<String, String> mockKafkaConsumerRecord =
                new KafkaConsumerRecords<String, String>(records).recordAt(0);

        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        Observable<KafkaConsumerRecord<String, String>> consumerRecordObservable2 = Observable.defer(() -> Observable.just(getMockKafkaConsumerRecord()));
        when(kafkaConsumer.toObservable()).thenReturn(Observable.merge(consumerRecordObservable, consumerRecordObservable2))
                .thenReturn(Observable.empty());
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(Math.round(Runtime.getRuntime().maxMemory() * 0.2));
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any())).thenReturn(false);

        when(controller.processConsumerRecord(any(KafkaConsumerRecord.class), any(MessageAdapter.class)))
                .thenReturn(Completable.complete());

        spiedMpfKafkaConsumer.processSqsMessages(new ArrayList<>(Arrays.asList(mockKafkaConsumerRecord)))
                .doOnError(err -> System.out.println("Error"))
                .doOnSuccess(x -> System.out.println(Json.encode(x)))
                .test()
                .awaitCount(1, () ->  testScheduler.advanceTimeBy(TIME_TO_SLEEP, TimeUnit.MILLISECONDS) , 1000)
                .assertNoErrors();


        verify(controller, never()).processConsumerRecord(any(), any());
        verify(mpfSqsClient, times(1)).sendMessageBatchToSqs(any(), anyBoolean());
        verify(kafkaConsumer, never()).toObservable();
        verify(kafkaConsumer, never()).resume();
        verify(kafkaConsumer, never()).pause();
        verify(kafkaConsumer, never()).rxSubscribe(anySet());
    }

    private KafkaConsumerRecords<String, String> getMockKafkaConsumerRecords(PartitionGroupConfiguration pgConfig) {
        return getMockKafkaConsumerRecords(pgConfig, true);
    }

    private KafkaConsumerRecords<String, String> getMockKafkaConsumerRecords(PartitionGroupConfiguration pgConfig,
                                                                             boolean setPublishedToPartitionGroup) {
        return getMockKafkaConsumerRecords(pgConfig, setPublishedToPartitionGroup, TOPIC, PARTITION, OFFSET, 1);
    }

    private KafkaConsumerRecords<String, String> getMockKafkaConsumerRecords(PartitionGroupConfiguration pgConfig,
                                                                             boolean setPublishedToPartitionGroup,
                                                                             String topic, int partition,
                                                                             long startingOffset, int numRecords) {
        TopicPartition topicPartition = new TopicPartition(TOPIC, PARTITION);
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2().withLicensePlate("licensePlate");
        MessageContext messageContext = new MessageContext().withHeaders(headers);
        PartitionGroupConfiguration partitionGroupConfiguration = Optional.ofNullable(pgConfig)
                .orElse(new PartitionGroupConfiguration());
        String key = Json.encode(partitionGroupConfiguration);
        List<ConsumerRecord<String, String>> consumerRecordList = new ArrayList<>();
        for (int i = 0; i < numRecords; i++) {
            ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(topic, partition, startingOffset + i, key,
                    Json.encode(createDeciderMessage(contextLogger, setPublishedToPartitionGroup).withContext(messageContext)
                            .withTotalMessageSize(500L)));
            consumerRecordList.add(consumerRecord);
        }
        Map<TopicPartition, List<ConsumerRecord<String, String>>> consumerRecordsMap = new HashMap<>();
        consumerRecordsMap.put(topicPartition, consumerRecordList);
        ConsumerRecords<String, String> consumerRecords = new ConsumerRecords<>(consumerRecordsMap);
        io.vertx.kafka.client.consumer.KafkaConsumerRecords<String, String> records =
                new KafkaConsumerRecordsImpl<>(consumerRecords);
        return new KafkaConsumerRecords<>(records);
    }

    private KafkaConsumerRecords<String, String> getMockEmptyKafkaConsumerRecords() {
        ConsumerRecords<String, String> consumerRecords = new ConsumerRecords<>(Map.of());
        io.vertx.kafka.client.consumer.KafkaConsumerRecords<String, String> records =
                new KafkaConsumerRecordsImpl<>(consumerRecords);
        return new KafkaConsumerRecords<>(records);
    }

    private KafkaConsumerRecord<String, String> getMockKafkaConsumerRecord() {
        return getMockKafkaConsumerRecords(null).recordAt(0);
    }

    private KafkaConsumerRecord<String, String> getMockKafkaConsumerRecord(PartitionGroupConfiguration pgConfig) {
        return getMockKafkaConsumerRecords(pgConfig).recordAt(0);
    }

    private KafkaConsumerRecord<String, String> getMockKafkaConsumerRecordWithSqsHeadersV2() {
        return MPFControllerTest.getMockKafkaConsumerRecordWithSqsHeadersV2(
                Json.encode(createDeciderMessage(contextLogger, false)), 0L);
    }

    private Message createDeciderMessage(ContextLogger logger, boolean setPublishedToPartitionGroup) {
        Message message = createMockDeciderMessage(logger);
        if (!setPublishedToPartitionGroup) {
            message.setPublishedToPartitionGroup(null);
        }
        return message;
    }
}

