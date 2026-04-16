/*
 *  Copyright (C) 2026. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.controller;

import com.tracelink.dnp.adminutils.memcached.TLMemcachedClient;
import com.tracelink.dnp.adminutils.memcached.TLMemcachedClientConfig;
import com.tracelink.dnp.adminutils.memcached.TLMemcachedClientProvider;
import com.tracelink.dnp.adminutils.memcached.TLMemcachedClientRegistry;
import com.tracelink.dnp.adminutils.mpf.message.MPFPayloadBase;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.adminutils.redis.exception.RedisTimeoutException;
import com.tracelink.dnp.adminutils.redis.exception.TLRedisClientException;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLMPFDeciderErrorHandler;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.headers.Headers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFException;
import com.tracelink.dnp.api.exceptions.MPFPoisonMessageException;
import com.tracelink.dnp.api.exceptions.NonRetryableException;
import com.tracelink.dnp.api.exceptions.RetryableException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLDeciderMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLErrorMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.MPFS3TagFile;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.messages.v2.response.TLFactMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLRequestMessageV2;
import com.tracelink.dnp.api.messages.v2.response.TLTimerMessageV2;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoAppMessageInfoTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ApplicationManagerFetchAppMessageInfoResponseV6;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.MpfSqsConfigurationTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.Data;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.exceptions.MPFMaxWaitCyclesExceededException;
import com.tracelink.dnp.sdk.exceptions.MPFMessageTooLargeException;
import com.tracelink.dnp.sdk.exceptions.MPFPostProcessingException;
import com.tracelink.dnp.sdk.exceptions.MPFSubmitTimerException;
import com.tracelink.dnp.sdk.exceptions.MPFWaitCycleException;
import com.tracelink.dnp.sdk.handlers.messages.TLMessageProcessor;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderErrorMessageProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpBaseDeciderProcessorV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.DnpMessageProcessorV2Builder;
import com.tracelink.dnp.sdk.handlers.messages.v2.messageflow.TLTransactionWorkflowRuntimeHandlerRx;
import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpDeciderProcessorRxV2;
import com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpTransactionWorkflowProcessorRx;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.models.HelloResponse;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapter;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapterV2Impl;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineTest;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConfig;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumerTest;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer;
import com.tracelink.dnp.sdk.mpf.kafka.OffsetTracker;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.MessageHolder;
import com.tracelink.dnp.sdk.mpf.parallelconsumer.controller.MPFBatchController;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.tracing.impl.TLOpenTelemetryClientVertxImpl;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.TraceMessageOperationInformation;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.exceptions.CompositeException;
import io.reactivex.observers.TestObserver;
import io.reactivex.plugins.RxJavaPlugins;
import io.vertx.core.json.Json;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordImpl;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordsImpl;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecords;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.mockito.MockitoAnnotations;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import org.powermock.reflect.Whitebox;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.Tag;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

import static com.tracelink.dnp.adminutils.mpf.MPFConstants.MPF_DECIDER_ERROR_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.DEFAULT_MAX_WAIT_CYCLES;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.INITIAL_DELAY_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.MESSAGE_ID_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.QUEUE_URL_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.RECEIPT_HANDLE_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.RECEIVE_COUNT_HEADER;
import static com.tracelink.dnp.sdk.mpf.controller.MPFController.EXCEPTION_THROWN_PUBLISHING_MESSAGES;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.CONSUMER_BATCH_ID_KEY;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.CONSUMER_CLIENT_ID_KEY;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.doesConsumerRecordContainHeader;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.ACTIVITY_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.APP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONSUMER_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONSUMER_MAX_POLL_RECORDS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONSUMER_POLL_INTERVAL_MS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CURRENT_TL_REGION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DATASPACE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DEAD_LETTER_QUEUE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE_ONE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.FACT_MESSAGE_TYPE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.LICENSE_PLATE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MAX_MESSAGE_PROCESSING_TIME_IN_MINS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE_V6;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_DEFAULT_DECIDER_NOTATION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MPF_DELIMITER;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.OWNER_ID_2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.TOPIC;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.VERSION_ID;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockActivityMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockActivityMultiRegionMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockActivityOutboundMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderResponseMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockErrorMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockMultiRegionResponseMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockNotificationMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockTimerMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockTimerMessageError;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockTimerRequestMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockTransactionWorkflowMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockV2Message;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockV2MessageJsonStringWithAdditionalFields;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMessageHolder;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockS3ThrottlingException;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getPayload;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.IS_RETRYABLE_BY_DEFAULT;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.MPF_TARGET_APP_HEADER;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.trimStack;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_CONSUMER_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_CONSUMER_PARTITION_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_FILE_SIZE_SUMMARY;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_OVER_MEMORY_LIMIT_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PARTITION_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PARTITION_NUMBER_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_TOPIC_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_WAIT_CYCLE_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_WAIT_CYCLE_EXCEEDED_COUNTER;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_PARTITION_GROUP;
import static junit.framework.TestCase.assertFalse;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertNotNull;
import static org.junit.Assert.assertNull;
import static org.junit.Assert.assertTrue;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyDouble;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doAnswer;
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

/**
 * Test class for MPFController.
 * <p>
 * Create 04NOV2021
 *
 * @author alyman
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({MPFKafkaProducer.class, MessageAdapterV2Impl.class, JsonSchemaManager.class,
        DefaultMetricRegistry.class, TLMemcachedClientRegistry.class,
        MessageUtils.class, TLOpenTelemetryClientVertxImpl.class})
public class MPFControllerTest extends MPFTestBaseHelper {

    private static final String PREFIX = "prefix";

    private static ContextLogger contextLogger;
    private static MPFController spiedController;
    private static MPFKafkaProducer kafkaProducer;
    private static MessageAdapter adapterV2;
    private static OffsetTracker offsetTracker;
    private static TLMessagePipelineManager pipelineManager;
    private TLMessagePipeline pipeline;
    private DefaultMetricRegistry metricRegistry;
    private Counter consumerCounter;
    private Counter waitCycleCounter;
    private Counter waitCycleExceededCounter;
    private Counter messageOverMemoryLimitCounter;
    private DistributionSummary messageSizeSummary;
    private DnpBaseDeciderProcessorV2 dnpBaseDeciderProcessor1;
    private DnpBaseDeciderErrorMessageProcessorV2 dnpBaseDeciderErrorMessageProcessorV2;
    private MPFBatchController batchController;
    private MPFKafkaConfig consumerConfig;
    private ArgumentCaptor<List<MPFPayloadBase>> s3UploadCaptor;
    private MPFS3Helper mpfs3Helper;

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

    @TLMessageHandler(
            messageType = "app1:decider-message-type:v1",
            messageService = MOCK_TRANSACTION_SERVICE_FQN
    )
    public static class TLTransactionWorkflowTest
            implements TLTransactionWorkflowRuntimeHandlerRx<SingleMessage<TLJsonObject>> {
        @Override
        public Single<TLDeciderReturnV2> processMessage(
                DnpContextRx dnpContextRx, SingleMessage<TLJsonObject> singleMessage) {
            return null;
        }
    }

    @Before
    public void setup() {
        MockitoAnnotations.initMocks(this);
    }

    @TLMPFDeciderErrorHandler(
            messageService = "app1:decider-message-service:v1"
    )
    public static class TLErrorDeciderTest implements TLErrorMessageHandlerRxV2<SingleMessage<TLObject>> {

        @Override
        public Single<TLDeciderReturnV2> processMessage(DnpContextRx dnpContextRx, SingleMessage mpfMessage) {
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

    public static class TransactionWorkflowTestProcessorV1 extends DnpTransactionWorkflowProcessorRx {

        String name;

        public TransactionWorkflowTestProcessorV1(DnpMessageProcessorV2Builder messageProcessorBuilder, String name) {
            super(messageProcessorBuilder);
            this.name = name;
        }

        @Override
        protected <T extends TLObject> Single<TLDeciderReturnV2> handleMessage(
                MPFIntermediateMessageV2 mpfIntermediateMessage, T payload) {
            TLFactMessageV2 factMessage = new TLFactMessageV2();
            factMessage.setMessageType(FACT_MESSAGE_TYPE);
            factMessage.setPayload(new HelloResponse());
            List<TLFactMessageV2> facts = new ArrayList<>();
            facts.add(factMessage);
            TLRequestMessageV2 deciderMessage = new TLRequestMessageV2();
            deciderMessage.setMessageType(DECIDER_MESSAGE_TYPE);
            deciderMessage.setMessageService(DECIDER_MESSAGE_SERVICE);
            deciderMessage.setPayload(new HelloResponse());
            TLDeciderReturnV2 deciderMessageReturn = new TLDeciderReturnV2();
            deciderMessageReturn.setFactList(facts);
            deciderMessageReturn.withRequest(deciderMessage);
            return Single.just(deciderMessageReturn);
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

    public static class ErrorDeciderTestProcessorV2 extends DnpBaseDeciderErrorMessageProcessorV2 {

        String name;
        String fqn;

        public ErrorDeciderTestProcessorV2(DnpMessageProcessorV2Builder messageProcessorBuilder, String name, String fqn) {
            super(messageProcessorBuilder);
            this.name = name;
            this.fqn = fqn;
        }

        @Override
        public String getName() {
            return name;
        }

        @Override
        public DnpContextBuilder.BuilderType getBuilderType() {
            return null;
        }

        @Override
        protected <T extends TLObject> Single<TLDeciderReturnV2> handleMessage(MPFIntermediateMessageV2 intermediateMessage, T payload) {
            return Single.just(new TLDeciderReturnV2()
                    .withFact(new TLFactMessageV2()
                            .withMessageType(FACT_MESSAGE_TYPE)
                            .withPayload(new HelloResponse()))
                    .withRequest(new TLRequestMessageV2()
                            .withMessageType(DECIDER_MESSAGE_TYPE)
                            .withPayload(new HelloResponse()))
                    .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE));
        }

        @Override
        public String getFQN() {
            return fqn;
        }

        @Override
        public boolean disableRouting() {
            return super.disableRouting();
        }
    }

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", MPFControllerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", MPFControllerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        init();
        Vertx vertx = VERTX;

        TLMemcachedClient memcachedClient = mock(TLMemcachedClient.class);
        when(memcachedClient.get(anyString())).thenReturn(Maybe.empty());
        when(memcachedClient.set(anyString(), anyString(), anyInt())).thenReturn(Single.just(true));
        TLMemcachedClientProvider provider = mock(TLMemcachedClientProvider.class);
        when(provider.getClient(any(TLMemcachedClientConfig.class))).thenReturn(Single.just(memcachedClient));
        mockStatic(TLMemcachedClientRegistry.class);
        when(TLMemcachedClientRegistry.getProvider()).thenReturn(provider);

        DnpContextRx context = mock(DnpContextRx.class);
        EventHeaders eventHeaders = mock(EventHeaders.class);
        when(eventHeaders.dataSpace()).thenReturn("default");
        Headers headers = mock(Headers.class);
        when(headers.event()).thenReturn(eventHeaders);
        when(context.headers()).thenReturn(headers);

        s3UploadCaptor = ArgumentCaptor.forClass(List.class);

        offsetTracker = mock(OffsetTracker.class);
        doNothing().when(offsetTracker).updateRecordWithMessageId(any(), any());
        doReturn(Completable.complete()).when(offsetTracker).postMessageProcessing(any());
        doReturn(Completable.complete()).when(offsetTracker).postMessageProcessing(any(), anyBoolean());
        doAnswer(i -> Single.just(i.getArgument(1))).when(offsetTracker).setHandlers(any(), anyMap());
        ClassLoader classLoader = mock(ClassLoader.class);
        Class clazz = ApplicationManagerFetchAppMessageInfoResponseV6.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);

        // Use unique UUID to get different module context hashes for different metric registry instances.
        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.builder(config).withModuleClassLoader(classLoader)
                .withApplicationId(DnpUtils.uuid())
                .withAppName(APP_NAME).build();

        JsonObject moduleConfig = JsonObject.of(moduleContext.getConfigMap());

        JsonSchemaManager jsonSchemaManager = PowerMockito.mock(JsonSchemaManager.class);
        mockStatic(JsonSchemaManager.class);
        when(JsonSchemaManager.getInstance(any(ModuleContext.class))).thenReturn(jsonSchemaManager);
        when(jsonSchemaManager.validateJson(any(), anyString(), anyString(), anyString(), any()))
                .thenReturn(Completable.complete());

        TLDeciderTest handler = new TLDeciderTest();
        DnpMessageProcessorV2Builder messageProcessorBuilder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(handler)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(LICENSE_PLATE)
                        .withScanRecord(createScanRecord(handler));
        dnpBaseDeciderProcessor1 = new TLMessagePipelineTest.DeciderTestProcessorV2(messageProcessorBuilder,
                PREFIX + DECIDER_MESSAGE_SERVICE + MPF_DELIMITER + DECIDER_MESSAGE_TYPE);
        DnpBaseDeciderProcessorV2 dnpBaseDeciderProcessor2 =
                new TLMessagePipelineTest.DeciderTestProcessorV2(messageProcessorBuilder,
                        PREFIX + DECIDER_MESSAGE_SERVICE + MPF_DEFAULT_DECIDER_NOTATION);
        TLTransactionWorkflowTest mfHandler = new TLTransactionWorkflowTest();
        DnpMessageProcessorV2Builder v2Builder = (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                .withMessageHandler(mfHandler)
                .withVertx(vertx)
                .withModuleConfig(moduleConfig)
                .withModuleContext(moduleContext)
                .withLicensePlate(LICENSE_PLATE)
                .withScanRecord(createScanRecord(mfHandler));

        DnpTransactionWorkflowProcessorRx transactionWorkflowDecider = new TransactionWorkflowTestProcessorV1(v2Builder,
                        "null::tracelink:ammodule:ambuild:app-name:[mockedMessageServiceFQN]:app-name:decider:v1");

        TLMessageHandlerRegistry handlerRegistry = new TLMessageHandlerRegistry();
        handlerRegistry.getDeciderHandlers().addDeciderHandler(dnpBaseDeciderProcessor1);
        handlerRegistry.getDeciderHandlers().addDeciderHandler(dnpBaseDeciderProcessor2);
        handlerRegistry.getTransactionWorkflowHandlers().addTransactionWorkflowHandler(transactionWorkflowDecider);
        handlerRegistry.getDeciderHandlers().addDeciderMessageService(DECIDER_MESSAGE_SERVICE, DECIDER_MESSAGE_TYPE);


        pipelineManager = spy(new TLMessagePipelineManager(moduleContext, vertx, handlerRegistry));
        when(pipelineManager.getApplicationType())
                .thenReturn(ActionFetchAppMessageInfoAppMessageInfoTypeDef.ApplicationType.SYSTEM);
        pipelineManager.setContextReqs(contextReqs);
        pipelineManager.setTLContext(context);

        TLErrorDeciderTest errorDeciderHandler = new TLErrorDeciderTest();
        DnpMessageProcessorV2Builder messageProcessorV2Builder =
                (DnpMessageProcessorV2Builder) new DnpMessageProcessorV2Builder()
                        .withMessageHandler(errorDeciderHandler)
                        .withVertx(vertx)
                        .withModuleConfig(moduleConfig)
                        .withModuleContext(moduleContext)
                        .withLicensePlate(LICENSE_PLATE)
                        .withScanRecord(createScanRecord(errorDeciderHandler))
                        .withApplicationCoordinator(applicationCoordinator)
                        .withPipelineManager(pipelineManager);
        dnpBaseDeciderErrorMessageProcessorV2 =
                new ErrorDeciderTestProcessorV2(messageProcessorV2Builder,
                        PREFIX + DECIDER_MESSAGE_SERVICE + MPF_DECIDER_ERROR_MESSAGE_TYPE,
                        PREFIX + DECIDER_MESSAGE_SERVICE);
        handlerRegistry.getErrorHandlers().addErrorHandler(dnpBaseDeciderErrorMessageProcessorV2);

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));

        Set<String> topicsToPoll = new HashSet<>(Collections.singletonList(TOPIC));
        consumerConfig = new MPFKafkaConfig()
                .withConsumerGroupName(CONSUMER_GROUP_NAME)
                .withConsumerMaxPollRecords(CONSUMER_MAX_POLL_RECORDS)
                .withConsumerPollIntervalMs(CONSUMER_POLL_INTERVAL_MS)
                .withMaxMessageProcessingTimeInMins(MAX_MESSAGE_PROCESSING_TIME_IN_MINS)
                .withTopicsToPoll(topicsToPoll)
                .withDeadletterQueueTopicName(DEAD_LETTER_QUEUE);

        mockStatic(MPFKafkaProducer.class);
        kafkaProducer = mock(MPFKafkaProducer.class);
        Mockito.when(MPFKafkaProducer.getInstance()).thenReturn(kafkaProducer);
        Mockito.when(kafkaProducer.createKafkaProducer()).thenReturn(Completable.complete());
        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());
        PowerMockito.doNothing().when(MPFKafkaProducer.class, "init", any(Vertx.class), any(ModuleContext.class));

        PowerMockito.spy(MessageUtils.class);
        TraceMessageOperationInformation mockOpInfo = new TraceMessageOperationInformation();
        PowerMockito.doReturn(mockOpInfo).when(MessageUtils.class, "buildSpanOperationInfo",
                any(Message.class), anyString(), any(ModuleContext.class), any());
        TLOperation mockOperation = mock(TLOperation.class);
        PowerMockito.doReturn(Try.success(mockOperation)).when(MessageUtils.class, "initiateSpan",
                any(TLOpenTelemetryClientVertxImpl.class), any(ContextLogger.class),
                any(TraceMessageOperationInformation.class), any());
        PowerMockito.doReturn(Try.success(null)).when(MessageUtils.class, "endSpan",
                any(TLOpenTelemetryClientVertxImpl.class), any(ContextLogger.class),
                any(TLOperation.class), any(TraceMessageOperationInformation.class), any());

        pipeline = mock(TLMessagePipeline.class);
        when(pipeline.getMaxWaitCycles()).thenReturn(DEFAULT_MAX_WAIT_CYCLES);
        when(pipeline.getPipelineManager()).thenReturn(pipelineManager);
        when(pipeline.getConfig()).thenReturn(new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withIsParallelConsumerEnabled(true).withParallelConsumer(new ParallelConsumer()));

        mockMetrics();
        MPFController mpfController = new MPFController(pipeline, consumerConfig);
        spiedController = spy(mpfController);
        mockStatic(MessageAdapterV2Impl.class);
        mockAdapterV2();
    }

    private void mockMetrics() {
        metricRegistry = DefaultMetricRegistry.instance(moduleContext);

        consumerCounter = mock(Counter.class);
        doReturn(consumerCounter).when(metricRegistry)
                .counter(eq(MPFKafkaConsumer.class), eq(MESSAGE_CONSUMER_PARTITION_COUNTER), anyList());
        waitCycleCounter = mock(Counter.class);
        doReturn(waitCycleCounter).when(metricRegistry)
                .counter(eq(MPFKafkaConsumer.class), eq(MESSAGE_WAIT_CYCLE_COUNTER));
        waitCycleExceededCounter = mock(Counter.class);
        doReturn(waitCycleExceededCounter).when(metricRegistry)
                .counter(eq(MPFKafkaConsumer.class), eq(MESSAGE_WAIT_CYCLE_EXCEEDED_COUNTER));
        messageOverMemoryLimitCounter = mock(Counter.class);
        doReturn(messageOverMemoryLimitCounter).when(metricRegistry)
                .counter(eq(MPFKafkaConsumer.class), eq(MESSAGE_OVER_MEMORY_LIMIT_COUNTER));
        messageSizeSummary = mock(DistributionSummary.class);
        doReturn(messageSizeSummary).when(metricRegistry)
                .summary(eq(MPFKafkaConsumer.class.getName()), eq(MESSAGE_FILE_SIZE_SUMMARY),
                        anyDouble(), anyBoolean(), anyList());
    }

    private void mockAdapter(KafkaConsumerRecord<String, String> consumerRecord) {
        mockAdapter(Json.decodeValue(consumerRecord.value(), Message.class));
    }

    private void mockAdapter(Message message) {
        when(MessageAdapterV2Impl.createAdapter(any(Message.class), any(TLMessagePipelineManager.class),
                anyString(), anyString(), anyInt())).thenCallRealMethod();
        MessageAdapterV2Impl adapterV2Object = (MessageAdapterV2Impl) MessageAdapterV2Impl
                .createAdapter(message, pipelineManager, "consumerClientId", "consumerBatchId",
                        MAX_MESSAGE_PROCESSING_TIME_IN_MINS)
                .blockingGet();
        adapterV2 = spy(adapterV2Object);


        when(MessageAdapterV2Impl.createAdapter(any(Message.class), any(TLMessagePipelineManager.class),
                anyString(), anyString(), anyInt())).thenReturn(Single.just(adapterV2));

        doReturn(Single.just(new ArrayList<>())).when(adapterV2)
                .processMessage(any(MPFPayloadBase.class), any(TLMessageProcessor.class));
        doReturn(Single.just(getMockKafkaOutboundMessageWrappers()))
                .when(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        when(adapterV2.uploadMessagesToS3(anyList())).thenReturn(Single.just(new HashMap<>()));
        doNothing().when(adapterV2).captureKafkaThrottleMetric();
        when(MessageAdapterV2Impl.getKafkaTopicName(any(Message.class))).thenCallRealMethod();
        mpfs3Helper = mock(MPFS3Helper.class);
        when(adapterV2.getMpfS3Helper()).thenReturn(mpfs3Helper);
    }

    private void mockAdapterV2() {
        mockAdapter(createMockV2Message(contextLogger).withTotalMessageSize(500L));
    }

    private void mockErrorAdapterV2() {
        mockAdapter(createMockErrorMessage(contextLogger));
    }

    private List<KafkaOutboundMessageWrapper> getMockKafkaOutboundMessageWrappers() {
        return MPFBaseUtil.getMockKafkaOutboundMessageWrappers(1);
    }

    @Test
    public void allowPrometheusFallbackTest() {
        MPFKafkaConfig consumerConfig = new MPFKafkaConfig()
                .withConsumerGroupName(CONSUMER_GROUP_NAME)
                .withConsumerMaxPollRecords(CONSUMER_MAX_POLL_RECORDS)
                .withConsumerPollIntervalMs(CONSUMER_POLL_INTERVAL_MS)
                .withMaxMessageProcessingTimeInMins(MAX_MESSAGE_PROCESSING_TIME_IN_MINS)
                .withTopicsToPoll(Set.of("topic"))
                .withDeadletterQueueTopicName(DEAD_LETTER_QUEUE);

        when(pipelineManager.getApplicationType())
                .thenReturn(ActionFetchAppMessageInfoAppMessageInfoTypeDef.ApplicationType.SYSTEM);
        MPFController controller = new MPFController(pipeline, consumerConfig);
        assertTrue(Whitebox.getInternalState(controller, "allowPrometheusFallback", MPFController.class));

        when(pipelineManager.getApplicationType())
                .thenReturn(ActionFetchAppMessageInfoAppMessageInfoTypeDef.ApplicationType.USER_APPLICATION);
        controller = new MPFController(pipeline, consumerConfig);
        assertTrue(Whitebox.getInternalState(controller, "allowPrometheusFallback", MPFController.class));

        when(pipelineManager.getApplicationType())
                .thenReturn(ActionFetchAppMessageInfoAppMessageInfoTypeDef.ApplicationType.OTHER);
        controller = new MPFController(pipeline, consumerConfig);
        assertTrue(Whitebox.getInternalState(controller, "allowPrometheusFallback", MPFController.class));

        when(pipelineManager.getApplicationType())
                .thenReturn(ActionFetchAppMessageInfoAppMessageInfoTypeDef.ApplicationType.LICENSED);
        controller = new MPFController(pipeline, consumerConfig);
        assertFalse(Whitebox.getInternalState(controller, "allowPrometheusFallback", MPFController.class));

        when(pipelineManager.getApplicationType())
                .thenReturn(ActionFetchAppMessageInfoAppMessageInfoTypeDef.ApplicationType.PLATFORM);
        controller = new MPFController(pipeline, consumerConfig);
        assertFalse(Whitebox.getInternalState(controller, "allowPrometheusFallback", MPFController.class));

        when(pipelineManager.getApplicationType())
                .thenReturn(ActionFetchAppMessageInfoAppMessageInfoTypeDef.ApplicationType.APPLICATION_SERVICE);
        controller = new MPFController(pipeline, consumerConfig);
        assertFalse(Whitebox.getInternalState(controller, "allowPrometheusFallback", MPFController.class));

        when(pipelineManager.getApplicationType())
                .thenReturn(ActionFetchAppMessageInfoAppMessageInfoTypeDef.ApplicationType.ENTERPRISE);
        controller = new MPFController(pipeline, consumerConfig);
        assertFalse(Whitebox.getInternalState(controller, "allowPrometheusFallback", MPFController.class));

        when(pipelineManager.getApplicationType())
                .thenReturn(ActionFetchAppMessageInfoAppMessageInfoTypeDef.ApplicationType.MULTIENTERPRISE);
        controller = new MPFController(pipeline, consumerConfig);
        assertFalse(Whitebox.getInternalState(controller, "allowPrometheusFallback", MPFController.class));

        when(pipelineManager.getApplicationType())
                .thenReturn(null);
        // use assertDoesNotThrow to make sure error was not thrown due to .contains(null) on set created using Set.of()
        controller = assertDoesNotThrow(() -> new MPFController(pipeline, consumerConfig));
        assertFalse(Whitebox.getInternalState(controller, "allowPrometheusFallback", MPFController.class));
    }

    @Test
    public void updateAllowPrometheusFallbackTest() {
        when(pipelineManager.getApplicationType())
                .thenReturn(ActionFetchAppMessageInfoAppMessageInfoTypeDef.ApplicationType.ENTERPRISE);
        MPFController controller = new MPFController(pipeline, consumerConfig);
        assertFalse(Whitebox.getInternalState(controller, "allowPrometheusFallback", MPFController.class));

        when(pipelineManager.getApplicationType())
                .thenReturn(ActionFetchAppMessageInfoAppMessageInfoTypeDef.ApplicationType.SYSTEM);
        controller.updateAllowPrometheusFallback();
        assertTrue(Whitebox.getInternalState(controller, "allowPrometheusFallback", MPFController.class));
    }

    @Test
    public void processConsumerRecordSuccess_v2() {
        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());
        String ccId = "ccId";
        String cbId = "cbId";
        String ccIdFromMock = "consumerClientId";
        String cbIdFromMock = "consumerBatchId";
        spiedController.processConsumerRecord(getMockMessageHolderV2(),ccId, cbId)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2).retrievePayload();
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(adapterV2).setMessageStateInMemcached();
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verifyStatic(MessageAdapterV2Impl.class, times(1));
        MessageAdapterV2Impl.createAdapter(any(), any(), eq(ccId), eq(cbId), eq(MAX_MESSAGE_PROCESSING_TIME_IN_MINS));
        assertEquals(ccIdFromMock, adapterV2.getMessageLogger().getBusinessContext().get(CONSUMER_CLIENT_ID_KEY));
        assertEquals(cbIdFromMock, adapterV2.getMessageLogger().getBusinessContext().get(CONSUMER_BATCH_ID_KEY));
    }

    @Test
    public void processConsumerRecordTagFileNoAppendTagsSuccess() {
        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());
        when(mpfs3Helper.addMessageSentTag(anyString(), any(S3TypeEnum.class), anyString()))
                .thenReturn(Completable.complete());
        String messageFile = "mpf-system/00/dataspace=default/"
                + "ownerid=00000000-0000-0000-0000-000000000000/messageFile";
        String tagFile = "fileS3Key";
        List<KafkaOutboundMessageWrapper> outgoingMessages = List.of(KafkaOutboundMessageWrapper.builder()
                .withTopicName("topicName")
                .withKafkaMessageJson("kafkaMessageJson")
                .withMessageType("messageType")
                .withPauseDuration(0)
                .withCallingAppName("anApp")
                .withTotalMessageSize(1023L)
                .withMessageSizeBucket("10.0 KB - 50.0 KB")
                .withS3MessageKey(messageFile)
                .withMpfS3TagFile(new MPFS3TagFile().withS3Key(tagFile)
                    .withS3TypeEnum(S3TypeEnum.STATIC))
                .build());
        doReturn(Single.just(outgoingMessages))
                .when(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));

        String ccId = "ccId";
        String cbId = "cbId";
        spiedController.processConsumerRecord(getMockMessageHolderV2(),ccId, cbId)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2).retrievePayload();
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(adapterV2).setMessageStateInMemcached();
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper).addMessageSentTag(eq("static/dataspace/app-name/ownerid=ownerId/" + tagFile),
                eq(S3TypeEnum.STATIC), eq(messageFile));
        verify(mpfs3Helper, never()).getObjectTags(anyString(), any(S3TypeEnum.class));
    }

    @Test
    public void processConsumerRecordTagFileAppendTagsSuccess() {
        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());
        ArgumentCaptor<List<Tag>> tagsCaptor = ArgumentCaptor.forClass(List.class);
        String tagKey = "tagKey";
        String tagValue = "tagValue";
        when(mpfs3Helper.getObjectTags(anyString(), any(S3TypeEnum.class)))
                .thenReturn(Single.just(List.of(Tag.builder().key(tagKey).value(tagValue).build())));
        when(mpfs3Helper.addMessageSentTag(anyString(), any(S3TypeEnum.class), anyString(), anyList()))
                .thenReturn(Completable.complete());
        String messageFile = "mpf-system/00/dataspace=default/"
                + "ownerid=00000000-0000-0000-0000-000000000000/messageFile";
        String prefix = "static/dataspace/app-name/ownerid=ownerId/";
        String tagFile = "fileS3Key";
        List<KafkaOutboundMessageWrapper> outgoingMessages = List.of(KafkaOutboundMessageWrapper.builder()
                .withTopicName("topicName")
                .withKafkaMessageJson("kafkaMessageJson")
                .withMessageType("messageType")
                .withPauseDuration(0)
                .withCallingAppName("anApp")
                .withTotalMessageSize(1023L)
                .withMessageSizeBucket("10.0 KB - 50.0 KB")
                .withS3MessageKey(messageFile)
                .withMpfS3TagFile(new MPFS3TagFile().withS3Key(tagFile)
                        .withS3TypeEnum(S3TypeEnum.STATIC)
                        .withShouldAppendTag(true))
                .build());
        doReturn(Single.just(outgoingMessages))
                .when(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));

        String ccId = "ccId";
        String cbId = "cbId";
        spiedController.processConsumerRecord(getMockMessageHolderV2(),ccId, cbId)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2).retrievePayload();
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(adapterV2).setMessageStateInMemcached();
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper).getObjectTags(eq(prefix + tagFile), eq(S3TypeEnum.STATIC));
        verify(mpfs3Helper).addMessageSentTag(eq(prefix + tagFile), eq(S3TypeEnum.STATIC), eq(messageFile), tagsCaptor.capture());
        verify(mpfs3Helper, never()).addMessageSentTag(anyString(), any(S3TypeEnum.class), anyString());
        List<Tag> tags = tagsCaptor.getValue();
        assertEquals(1, tags.size());
        assertEquals(tagKey, tags.get(0).key());
        assertEquals(tagValue, tags.get(0).value());
    }

    @Test
    public void processConsumerRecordMultipleTagFilesSuccess() {
        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());
        ArgumentCaptor<List<Tag>> tagsCaptor = ArgumentCaptor.forClass(List.class);
        String tagKey = "tagKey";
        String tagValue = "tagValue";
        when(mpfs3Helper.getObjectTags(anyString(), any(S3TypeEnum.class)))
                .thenReturn(Single.just(List.of(Tag.builder().key(tagKey).value(tagValue).build())));
        when(mpfs3Helper.addMessageSentTag(anyString(), any(S3TypeEnum.class), anyString(), anyList()))
                .thenReturn(Completable.complete());
        when(mpfs3Helper.addMessageSentTag(anyString(), any(S3TypeEnum.class), anyString()))
                .thenReturn(Completable.complete());
        String messageFile1 = "mpf-system/00/dataspace=default/"
                + "ownerid=00000000-0000-0000-0000-000000000000/messageFile";
        String messageFile2 = "mpf-system/00/dataspace=default/"
                + "ownerid=00000000-0000-0000-0000-000000000000/messageFile2";
        String prefix1 = "static/dataspace/app-name/ownerid=ownerId/";
        String prefix2 = "dynamic/dataspace/app-name/ownerid=ownerId/";
        String tagFile1 = "fileS3Key1";
        String tagFile2 = "fileS3Key2";
        List<KafkaOutboundMessageWrapper> outgoingMessages = List.of(KafkaOutboundMessageWrapper.builder()
                .withTopicName("topicName")
                .withKafkaMessageJson("kafkaMessageJson")
                .withMessageType("messageType")
                .withPauseDuration(0)
                .withCallingAppName("anApp")
                .withTotalMessageSize(1023L)
                .withMessageSizeBucket("10.0 KB - 50.0 KB")
                .withS3MessageKey(messageFile1)
                .withMpfS3TagFile(new MPFS3TagFile().withS3Key(tagFile1)
                        .withS3TypeEnum(S3TypeEnum.STATIC)
                        .withShouldAppendTag(true))
                .build(),
                KafkaOutboundMessageWrapper.builder()
                        .withTopicName("topicName")
                        .withKafkaMessageJson("kafkaMessageJson")
                        .withMessageType("messageType")
                        .withPauseDuration(0)
                        .withCallingAppName("anApp")
                        .withTotalMessageSize(1023L)
                        .withMessageSizeBucket("10.0 KB - 50.0 KB")
                        .withS3MessageKey(messageFile2)
                        .withMpfS3TagFile(new MPFS3TagFile().withS3Key(tagFile2)
                                .withS3TypeEnum(S3TypeEnum.DYNAMIC)
                                .withShouldAppendTag(false))
                        .build());
        doReturn(Single.just(outgoingMessages))
                .when(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));

        String ccId = "ccId";
        String cbId = "cbId";
        spiedController.processConsumerRecord(getMockMessageHolderV2(),ccId, cbId)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2).retrievePayload();
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(adapterV2).setMessageStateInMemcached();
        verify(kafkaProducer, times(2)).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper).getObjectTags(eq(prefix1 + tagFile1), eq(S3TypeEnum.STATIC));
        verify(mpfs3Helper).addMessageSentTag(eq(prefix1 + tagFile1), eq(S3TypeEnum.STATIC), eq(messageFile1), tagsCaptor.capture());
        verify(mpfs3Helper).addMessageSentTag(eq(prefix2 + tagFile2), eq(S3TypeEnum.DYNAMIC), eq(messageFile2));
        List<List<Tag>> tagsList = tagsCaptor.getAllValues();
        assertEquals(1, tagsList.size());
        assertEquals(1, tagsList.get(0).size());
        assertEquals(tagKey, tagsList.get(0).get(0).key());
        assertEquals(tagValue, tagsList.get(0).get(0).value());
    }

    @Test
    public void processConsumerRecordTagFileNotFoundSuccess() {
        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());
        when(mpfs3Helper.addMessageSentTag(anyString(), any(S3TypeEnum.class), anyString()))
                .thenReturn(Completable.error(S3Exception.builder().statusCode(404).message("Not Found").build()));
        String messageFile = "mpf-system/00/dataspace=default/"
                + "ownerid=00000000-0000-0000-0000-000000000000/messageFile";
        String tagFile = "fileS3Key";
        List<KafkaOutboundMessageWrapper> outgoingMessages = List.of(KafkaOutboundMessageWrapper.builder()
                .withTopicName("topicName")
                .withKafkaMessageJson("kafkaMessageJson")
                .withMessageType("messageType")
                .withPauseDuration(0)
                .withCallingAppName("anApp")
                .withTotalMessageSize(1023L)
                .withMessageSizeBucket("10.0 KB - 50.0 KB")
                .withS3MessageKey(messageFile)
                .withMpfS3TagFile(new MPFS3TagFile().withS3Key(tagFile)
                        .withS3TypeEnum(S3TypeEnum.STATIC))
                .build());
        doReturn(Single.just(outgoingMessages))
                .when(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));

        String ccId = "ccId";
        String cbId = "cbId";
        spiedController.processConsumerRecord(getMockMessageHolderV2(),ccId, cbId)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2).retrievePayload();
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(adapterV2).setMessageStateInMemcached();
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(mpfs3Helper).addMessageSentTag(eq("static/dataspace/app-name/ownerid=ownerId/" + tagFile),
                eq(S3TypeEnum.STATIC), eq(messageFile));
        verify(mpfs3Helper, never()).getObjectTags(anyString(), any(S3TypeEnum.class));
    }

    @Test
    public void processConsumerNullCheckOnFinishedProcessing() {
        AtomicBoolean npeCaught = new AtomicBoolean(false);
        RxJavaPlugins.setErrorHandler(err -> {
            npeCaught.set(true);
            err.printStackTrace();
        });

        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.error(new KafkaException()));
        String ccId = "ccId";
        String cbId = "cbId";
        TestObserver<Void> disposable = spiedController.processConsumerRecord(getMockMessageHolderV2(),ccId, cbId)
                .test()
                .awaitCount(1);
        disposable.dispose();

        assertFalse(npeCaught.get());
    }

    @Test
    public void batchProcessConsumerRecordSuccess_v2() {
        batchController = new MPFBatchController(pipeline, consumerConfig);
        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());
        String ccId = "ccId";
        String cbId = "cbId";
        String ccIdFromMock = "consumerClientId";
        String cbIdFromMock = "consumerBatchId";
        batchController.processConsumerRecord(getMockMessageHolderV2(),ccId, cbId)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2).retrievePayload();
        verify(adapterV2, times(2)).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(adapterV2, never()).setMessageStateInMemcached();
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verifyStatic(MessageAdapterV2Impl.class, times(1));
        MessageAdapterV2Impl.createAdapter(any(), any(), eq(ccId), eq(cbId), eq(MAX_MESSAGE_PROCESSING_TIME_IN_MINS));
        assertEquals(ccIdFromMock, adapterV2.getMessageLogger().getBusinessContext().get(CONSUMER_CLIENT_ID_KEY));
        assertEquals(cbIdFromMock, adapterV2.getMessageLogger().getBusinessContext().get(CONSUMER_BATCH_ID_KEY));
    }

    @Test
    public void processConsumerRecordPublishingError() {
        when(adapterV2.createKafkaMessages(anyMap(), any(MPFKafkaConfig.class)))
                .thenReturn(Single.error(new CompositeException(new KeyNotFoundException("Topic not found"),
                        new MPFBadRequestException("Topic not found"))))
                .thenReturn(Single.just(
                        List.of(KafkaOutboundMessageWrapper.builder()
                                .withS3MessageKey("id")
                                .withTopicName("topicName")
                                .withKafkaMessageJson("kafkaMessageJson")
                                .withMessageType("messageType")
                                .withPauseDuration(0)
                                .withCallingAppName("anApp")
                                .withTotalMessageSize(1023L)
                                .withMessageSizeBucket("10.0 KB - 50.0 KB")
                                .build())));

        when(adapterV2.uploadMessagesToS3(anyList()))
                .thenReturn(Single.just(Map.of("id", new Message())));
        adapterV2.getModuleContext().getConfigMap().put(IS_RETRYABLE_BY_DEFAULT, "true");
        spiedController.processConsumerRecord(getMockMessageHolderV2(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();
        verify(adapterV2).retrievePayload();
        verify(adapterV2, times(2)).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2, times(2)).uploadMessagesToS3(anyList());
        verify(adapterV2).setMessageStateInMemcached();
        verify(adapterV2).setErrorMessageState();
        verify(adapterV2, never()).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processConsumerRecordPublishingErrorNonRetryable() {
        when(adapterV2.createKafkaMessages(anyMap(), any(MPFKafkaConfig.class)))
                .thenReturn(Single.error(new NonRetryableException("Non-retry-able error")))
                .thenReturn(Single.just(
                        List.of(KafkaOutboundMessageWrapper.builder()
                                .withS3MessageKey("id")
                                .withTopicName("topicName")
                                .withKafkaMessageJson("kafkaMessageJson")
                                .withMessageType("messageType")
                                .withPauseDuration(0)
                                .withCallingAppName("anApp")
                                .withTotalMessageSize(1023L)
                                .withMessageSizeBucket("10.0 KB - 50.0 KB")
                                .build())));
        when(adapterV2.uploadMessagesToS3(anyList()))
                .thenReturn(Single.just(Map.of("id", new Message())));
        adapterV2.getModuleContext().getConfigMap().put(IS_RETRYABLE_BY_DEFAULT, "true");
        spiedController.processConsumerRecord(getMockMessageHolderV2(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2).retrievePayload();
        verify(adapterV2, times(2)).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2, times(2)).uploadMessagesToS3(anyList());
        verify(adapterV2).setMessageStateInMemcached();
        verify(adapterV2).setErrorMessageState();
        verify(adapterV2).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processConsumerRecordPublishingErrorUnableToPublishToDLQ() {
        when(adapterV2.createKafkaMessages(anyMap(), any(MPFKafkaConfig.class)))
                .thenReturn(Single.error(new CompositeException(new KeyNotFoundException("Topic not found"),
                        new MPFBadRequestException("Topic not found"))));

        when(adapterV2.uploadMessagesToS3(anyList()))
                .thenReturn(Single.just(Map.of("id", new Message())));
        adapterV2.getModuleContext().getConfigMap().put(IS_RETRYABLE_BY_DEFAULT, "true");
        spiedController.processConsumerRecord(getMockMessageHolderV2(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertError(MPFPostProcessingException.class);
        verify(adapterV2).retrievePayload();
        verify(adapterV2, times(2)).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2, times(2)).uploadMessagesToS3(anyList());
        verify(adapterV2).setMessageStateInMemcached();
        verify(adapterV2, times(2)).setErrorMessageState();
        verify(adapterV2, never()).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        verify(kafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processConsumerRecordPublishingErrorUnableToPublishToDLQNonRetryable() {
        when(adapterV2.createKafkaMessages(anyMap(), any(MPFKafkaConfig.class)))
                .thenReturn(Single.error(new NonRetryableException("Non-retry-able error")));

        when(adapterV2.uploadMessagesToS3(anyList()))
                .thenReturn(Single.just(Map.of("id", new Message())));
        adapterV2.getModuleContext().getConfigMap().put(IS_RETRYABLE_BY_DEFAULT, "true");
        spiedController.processConsumerRecord(getMockMessageHolderV2(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertError(NonRetryableException.class);
        verify(adapterV2).retrievePayload();
        verify(adapterV2, times(2)).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2, times(2)).uploadMessagesToS3(anyList());
        verify(adapterV2).setMessageStateInMemcached();
        verify(adapterV2, times(2)).setErrorMessageState();
        verify(adapterV2).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        verify(kafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processConsumerRecordPublishingErrorUnableToUpdateMessageState() {
        when(adapterV2.createKafkaMessages(anyMap(), any(MPFKafkaConfig.class)))
                .thenReturn(Single.error(new CompositeException(new KeyNotFoundException("Topic not found"),
                        new MPFBadRequestException("Topic not found"))))
                .thenReturn(Single.just(List.of(KafkaOutboundMessageWrapper.builder()
                        .withS3MessageKey("id")
                        .withTopicName("topicName")
                        .withKafkaMessageJson("kafkaMessageJson")
                        .withMessageType("messageType")
                        .withPauseDuration(0)
                        .withCallingAppName("anApp")
                        .withTotalMessageSize(1023L)
                        .withMessageSizeBucket("10.0 KB - 50.0 KB")
                        .build())));
        when(adapterV2.setMessageStateInMemcached())
                .thenReturn(Completable.error(new TimeoutException("Timeout connecting to memcached")));

        when(adapterV2.uploadMessagesToS3(anyList()))
                .thenReturn(Single.just(Map.of("id", new Message())));
        adapterV2.getModuleContext().getConfigMap().put(IS_RETRYABLE_BY_DEFAULT, "true");
        spiedController.processConsumerRecord(getMockMessageHolderV2(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertError(TimeoutException.class);
        verify(adapterV2).retrievePayload();
        verify(adapterV2, times(2)).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2, times(2)).uploadMessagesToS3(anyList());
        verify(adapterV2, times(2)).setMessageStateInMemcached();
        verify(adapterV2, times(2)).setErrorMessageState();
        verify(adapterV2, never()).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processConsumerRecordProcessMessageMPFSubmitTimerException_RetriesNotExceeded_SendToSQS() {
        MessageHolder record = getMockMessageHolderRecord();

        doReturn(Single.error(new MPFSubmitTimerException("submit timer exception")))
                .when(adapterV2).processMessage(any(MPFPayloadBase.class), any(TLMessageProcessor.class));

        int currRetryCount = 3;
        record.getConsumerRecord().getDelegate().record().headers()
                .add(new RecordHeader(RECEIVE_COUNT_HEADER, String.valueOf(currRetryCount).getBytes(StandardCharsets.UTF_8)));

        int maxRetries = 6;
        ActionFetchAppMessageInfoMessagePipelineTypeDef mockConfig = mock(ActionFetchAppMessageInfoMessagePipelineTypeDef.class);
        when(pipeline.getConfig()).thenReturn(mockConfig);
        when(mockConfig.getMpfSqsConfiguration()).thenReturn(new MpfSqsConfigurationTypeDefinition().withMpfSqsRetries(maxRetries));

        spiedController.processConsumerRecord(record,"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertError(ex -> ex instanceof MPFSubmitTimerException);

        // Should not go to DLQ since receiveCount is lesser than maxRetries
        verify(adapterV2, never()).updateAndReturnMessageForError(any(), any());
    }

    @Test
    public void processConsumerRecordProcessMessageMPFSubmitTimerException_RetriesExceeded_SendToDLQ() {
        MessageHolder record = getMockMessageHolderRecord();

        doReturn(Single.error(new MPFSubmitTimerException("submit timer exception")))
                .when(adapterV2).processMessage(any(MPFPayloadBase.class), any(TLMessageProcessor.class));

        int currRetryCount = 5;
        record.getConsumerRecord().getDelegate().record().headers()
                .add(new RecordHeader(RECEIVE_COUNT_HEADER, String.valueOf(currRetryCount).getBytes(StandardCharsets.UTF_8)));

        int maxRetries = 6;
        ActionFetchAppMessageInfoMessagePipelineTypeDef mockConfig = mock(ActionFetchAppMessageInfoMessagePipelineTypeDef.class);
        when(pipeline.getConfig()).thenReturn(mockConfig);
        when(mockConfig.getMpfSqsConfiguration()).thenReturn(new MpfSqsConfigurationTypeDefinition().withMpfSqsRetries(maxRetries));

        spiedController.processConsumerRecord(record,"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertComplete();

        // Should go to DLQ since receiveCount is equal to maxRetries - 1
        // As per the code, the actual number of retries is one less than the value of maxRetries in the config
        verify(adapterV2).updateAndReturnMessageForError(any(), any());
    }

    @Test
    public void processConsumerRecordProcessMessageMPFSubmitTimerException_RetriesExceeded_NoReceiveCount_SendToDLQ() {
        MessageHolder record = getMockMessageHolderRecord();

        doReturn(Single.error(new MPFSubmitTimerException("submit timer exception")))
                .when(adapterV2).processMessage(any(MPFPayloadBase.class), any(TLMessageProcessor.class));

        int maxRetries = 1;
        ActionFetchAppMessageInfoMessagePipelineTypeDef mockConfig = mock(ActionFetchAppMessageInfoMessagePipelineTypeDef.class);
        when(pipeline.getConfig()).thenReturn(mockConfig);
        when(mockConfig.getMpfSqsConfiguration()).thenReturn(new MpfSqsConfigurationTypeDefinition().withMpfSqsRetries(maxRetries));

        spiedController.processConsumerRecord(record,"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertComplete();

        // Should go to DLQ since receiveCount is equal to maxRetries - 1
        // As per the code, the actual number of retries is one less than the value of maxRetries in the config
        verify(adapterV2).updateAndReturnMessageForError(any(), any());
    }

    @Test
    public void processConsumerRecordProcessMessageMPFPostProcessingException_RetriesExceeded_SendToDLQ() {
        MessageHolder record = getMockMessageHolderRecord();

        doReturn(Single.error(new MPFPostProcessingException("PostProcessing exception", new RetryableException("retryable exception"))))
                .when(adapterV2).processMessage(any(MPFPayloadBase.class), any(TLMessageProcessor.class));

        int currRetryCount = 5;
        record.getConsumerRecord().getDelegate().record().headers()
                .add(new RecordHeader(RECEIVE_COUNT_HEADER, String.valueOf(currRetryCount).getBytes(StandardCharsets.UTF_8)));

        int maxRetries = 6;
        ActionFetchAppMessageInfoMessagePipelineTypeDef mockConfig = mock(ActionFetchAppMessageInfoMessagePipelineTypeDef.class);
        when(pipeline.getConfig()).thenReturn(mockConfig);
        when(mockConfig.getMpfSqsConfiguration()).thenReturn(new MpfSqsConfigurationTypeDefinition().withMpfSqsRetries(maxRetries));

        spiedController.processConsumerRecord(record,"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertComplete();

        // Should go to DLQ since receiveCount is equal to maxRetries - 1
        // As per the code, the actual number of retries is one less than the value of maxRetries in the config
        verify(adapterV2).updateAndReturnMessageForError(any(), any());
    }

    @Test
    public void processConsumerRecordProcessMessageMPFSubmitTimerException_PCEnabled_RetriesNotExceeded_SendToSQS() {
        MessageHolder record = getMockMessageHolderRecord();

        doReturn(Single.error(new MPFSubmitTimerException("submit timer exception")))
                .when(adapterV2).processMessage(any(MPFPayloadBase.class), any(TLMessageProcessor.class));

        int currRetryCount = 4;
        record.getConsumerRecord().getDelegate().record().headers()
                .add(new RecordHeader(RECEIVE_COUNT_HEADER, String.valueOf(currRetryCount).getBytes(StandardCharsets.UTF_8)));

        int maxRetries = 3;
        int maxRetriesPCConfig = 6;
        ActionFetchAppMessageInfoMessagePipelineTypeDef mockConfig = mock(ActionFetchAppMessageInfoMessagePipelineTypeDef.class);
        when(pipeline.getConfig()).thenReturn(mockConfig);
        when(mockConfig.getMpfSqsConfiguration()).thenReturn(new MpfSqsConfigurationTypeDefinition().withMpfSqsRetries(maxRetries));
        when(mockConfig.getIsParallelConsumerEnabled()).thenReturn(true);
        when(mockConfig.getParallelConsumer()).thenReturn(mock(ParallelConsumer.class));
        when(mockConfig.getParallelConsumer().getMpfSqsConfiguration()).thenReturn(new MpfSqsConfigurationTypeDefinition().withMpfSqsRetries(maxRetriesPCConfig));

        spiedController.processConsumerRecord(record,"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertError(ex -> ex instanceof MPFSubmitTimerException);

        // Should not go to DLQ since receiveCount is lesser than maxRetries for the PC Config since we simulate PC enabled
        verify(adapterV2, never()).updateAndReturnMessageForError(any(), any());
    }

    @Test
    public void processConsumerRecord_processMessageMPFPoisonMessageException() {
        MPFPoisonMessageException mockPoisonException = new MPFPoisonMessageException("poison message detected");
        doReturn(Single.error(mockPoisonException)).when(adapterV2).shouldMessageBeSkipped();
        doReturn(Single.just(createMockErrorMessage(contextLogger))).when(adapterV2)
                .updateAndReturnMessageForError(eq(mockPoisonException), any());

        MessageHolder record = getMockMessageHolderRecord();
        spiedController.processConsumerRecord(record, "consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertComplete()
                .assertNoErrors();

        verify(spiedController, times(1)).handleMPFPoisonMessageException(
                eq(record), eq(record.getConsumerRecord()), eq(mockPoisonException));
        verify(adapterV2, never()).setErrorMessageState();
    }

    @Test
    public void processConsumerRecordWithBatchProcessing_processMessageMPFPoisonMessageException() {
        MPFPoisonMessageException mockPoisonException = new MPFPoisonMessageException("poison message detected");
        doReturn(Single.error(mockPoisonException)).when(adapterV2).shouldMessageBeSkipped(true);
        doReturn(Single.just(createMockErrorMessage(contextLogger))).when(adapterV2)
                .updateAndReturnMessageForError(eq(mockPoisonException), any());

        MessageHolder record = getMockMessageHolderRecord();
        spiedController.processConsumerRecordWithBatchProcessing(record, offsetTracker,
                        "consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertComplete()
                .assertNoErrors();

        verify(spiedController, times(1)).handleMPFPoisonMessageException(
                eq(record), eq(record.getConsumerRecord()), eq(mockPoisonException));
        verify(adapterV2, never()).setErrorMessageState();
    }

    @Test
    public void processConsumerRecord_processMessageMPFPoisonMessageException_errorInHandling() {
        MPFPoisonMessageException mockPoisonException = new MPFPoisonMessageException("poison message detected");
        doReturn(Single.error(mockPoisonException)).when(adapterV2).shouldMessageBeSkipped();

        MessageHolder record = getMockMessageHolderRecord();
        String mockRuntimeErrorMessage = "Mock error message";
        RuntimeException mockRuntimeException = new RuntimeException(mockRuntimeErrorMessage);
        doReturn(Completable.error(mockRuntimeException)).when(spiedController)
                .handleMPFPoisonMessageException(eq(record), eq(record.getConsumerRecord()), eq(mockPoisonException));

        spiedController.processConsumerRecord(record, "consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertError(RuntimeException.class)
                .assertErrorMessage(mockRuntimeErrorMessage);
    }

    @Test
    public void processConsumerRecordWithBatchProcessing_processMessageMPFPoisonMessageException_errorInHandling() {
        MPFPoisonMessageException mockPoisonException = new MPFPoisonMessageException("poison message detected");
        doReturn(Single.error(mockPoisonException)).when(adapterV2).shouldMessageBeSkipped(true);

        MessageHolder record = getMockMessageHolderRecord();
        String mockRuntimeErrorMessage = "Mock error message";
        RuntimeException mockRuntimeException = new RuntimeException(mockRuntimeErrorMessage);
        doReturn(Completable.error(mockRuntimeException)).when(spiedController)
                .handleMPFPoisonMessageException(eq(record), eq(record.getConsumerRecord()), eq(mockPoisonException));

        spiedController.processConsumerRecordWithBatchProcessing(record, offsetTracker,
                        "consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertError(RuntimeException.class)
                .assertErrorMessage(mockRuntimeErrorMessage);
    }

    @Test
    public void processConsumerRecordProcessMessageS3ThrottlingException() {
        doReturn(Single.error(getMockS3ThrottlingException()))
                .when(adapterV2).processMessage(any(MPFPayloadBase.class), any(TLMessageProcessor.class));
        MessageHolder record = getMockMessageHolderV2();
        spiedController.processConsumerRecord(record,"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertError(S3Exception.class);

        verify(adapterV2).retrievePayload();
        verify(adapterV2, never()).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2, never()).uploadMessagesToS3(anyList());
        verify(adapterV2, atLeastOnce()).setMessageStateInMemcached();
        verify(adapterV2, atLeastOnce()).setErrorMessageState();
        verify(kafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processConsumerRecordProcessMessageAnotherS3ThrottlingException() {
        doReturn(Single.error(getMockS3ThrottlingException()))
                .when(adapterV2).processMessage(any(MPFPayloadBase.class), any(TLMessageProcessor.class));
        KafkaConsumerRecord<String, String> record = getMockKafkaConsumerRecordWithSqsHeadersV2(Json.encode(createMockV2Message(contextLogger)), 5);
        spiedController.processConsumerRecord(new MessageHolder(record),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertError(S3Exception.class);

        verify(adapterV2).retrievePayload();
        verify(adapterV2, never()).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2, never()).uploadMessagesToS3(anyList());
        verify(adapterV2, atLeastOnce()).setMessageStateInMemcached();
        verify(adapterV2, atLeastOnce()).setErrorMessageState();
        verify(kafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processConsumerRecordRetrievePayloadS3ThrottlingException() {
        when(adapterV2.retrievePayload()).thenReturn(Completable.error(getMockS3ThrottlingException()));
        MessageHolder record = getMockMessageHolderV2();
        spiedController.processConsumerRecord(record,"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertError(S3Exception.class);

        verify(adapterV2).retrievePayload();
        verify(adapterV2, never()).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2, never()).uploadMessagesToS3(anyList());
        verify(adapterV2).setMessageStateInMemcached();
        verify(adapterV2, atLeastOnce()).setErrorMessageState();
        verify(kafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processConsumerRecordErrorWhileProcessing_v2() {
        Message message = createMockNotificationMessage(contextLogger).withMessageService(null);
        MessageHolder consumerRecord = getMockMessageHolderV2(message);

        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());
        doReturn(message).when(adapterV2).getMessage();
        doReturn(Single.error(new MPFException("Error"))).when(adapterV2)
                .processMessage(any(MPFPayloadBase.class), any(TLMessageProcessor.class));
        doReturn(Single.just(message)).when(adapterV2)
                .updateAndReturnMessageForError(any(MPFException.class), any(MPFKafkaConfig.class));
        spiedController.processConsumerRecord(consumerRecord,"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2).retrievePayload();
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(adapterV2).updateAndReturnMessageForError(any(MPFException.class), any(MPFKafkaConfig.class));
        verify(adapterV2).setMessageStateInMemcached();
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processConsumerRecordKeyNotFoundNoStack() {
        PowerMockito.when(prefixLookupManager.getMsgHandlerPrefix(anyString(), anyString(), anyString(),
                anyString(), any(MPFMessageClass.class), anyBoolean())).thenReturn(
                Single.error(new KeyNotFoundException("Key not found")));
        spiedController.processConsumerRecord(getMockMessageHolderV2(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2).retrievePayload();
        verify(adapterV2, never()).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(s3UploadCaptor.capture());
        verify(adapterV2).setMessageStateInMemcached();
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));

        verifyTimerMessageUpload();
    }

    @Test
    public void processConsumerRecordRetryableTLRedisClientNoStack() {
        PowerMockito.when(prefixLookupManager.getMsgHandlerPrefix(anyString(), anyString(), anyString(),
                anyString(), any(MPFMessageClass.class), anyBoolean())).thenReturn(
                Single.error(new TLRedisClientException("Oops")));

        Map<String, Object> configMap = moduleContext.getConfigMap();
        configMap.put(IS_RETRYABLE_BY_DEFAULT, true);
        spiedController.processConsumerRecord(getMockMessageHolderV2(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2).retrievePayload();
        verify(adapterV2, never()).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(adapterV2, atLeastOnce()).setMessageStateInMemcached();
        verify(adapterV2, atLeastOnce()).setErrorMessageState();
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processConsumerRecordProcessorNotFoundFailureNoStack() {
        PowerMockito.when(prefixLookupManager.getMsgHandlerPrefix(anyString(), anyString(), anyString(),
                anyString(), any(MPFMessageClass.class), anyBoolean())).thenReturn(
                Single.just(Pair.of("badPrefix", "ownerId")));

        spiedController.processConsumerRecord(getMockMessageHolderV2(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertNoErrors();

        verify(adapterV2).retrievePayload();
        verify(adapterV2, never()).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(adapterV2, atLeastOnce()).setMessageStateInMemcached();
        verify(adapterV2, atLeastOnce()).setErrorMessageState();
        verify(adapterV2, never()).processMessage(any(), eq(dnpBaseDeciderProcessor1));
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processConsumerRecordKeyNotFoundWithStack() {
        PowerMockito.when(prefixLookupManager.getMsgHandlerPrefix(anyString(), anyString(), anyString(),
                anyString(), any(MPFMessageClass.class), anyBoolean())).thenReturn(
                Single.error(new KeyNotFoundException("Key not found")));
        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());
        Message message = (Message) adapterV2.getMessage();
        when(mpfs3Helper.getAndDecodeS3File(anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(message));
        message.setStack(List.of(new MessageStackEntry().withMessageProcessingId("id")
                .withMessageType(DECIDER_MESSAGE_TYPE).withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                .withDataspace(DATASPACE).withOwnerId(OWNER_ID).withApplicationOwnerId(OWNER_ID)
                .withS3VersionId(VERSION_ID).withOriginatingTLRegion(CURRENT_TL_REGION)));
        spiedController.processConsumerRecord(getMockMessageHolderV2(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2).retrievePayload();
        verify(adapterV2, never()).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(s3UploadCaptor.capture());
        verify(adapterV2, atLeastOnce()).setMessageStateInMemcached();
        verify(adapterV2, atLeastOnce()).setErrorMessageState();
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));

        veridyStackEntry();
    }

    @Test
    public void processConsumerRecordProcessorNotFoundWithStack() {
        PowerMockito.when(prefixLookupManager.getMsgHandlerPrefix(anyString(), anyString(), anyString(),
                anyString(), any(MPFMessageClass.class), anyBoolean())).thenReturn(
                Single.just(Pair.of("badPrefix", "ownerId")));
        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());
        Message message = (Message) adapterV2.getMessage();
        when(mpfs3Helper.getAndDecodeS3File(anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(message));
        message.setStack(List.of(new MessageStackEntry().withMessageProcessingId("id")
                .withMessageType(DECIDER_MESSAGE_TYPE).withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                .withDataspace(DATASPACE).withOwnerId(OWNER_ID).withApplicationOwnerId(OWNER_ID)
                .withS3VersionId(VERSION_ID).withOriginatingTLRegion(CURRENT_TL_REGION)));
        spiedController.processConsumerRecord(getMockMessageHolderV2(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2).retrievePayload();
        verify(adapterV2, never()).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(s3UploadCaptor.capture());
        verify(adapterV2).setMessageStateInMemcached();
        verify(adapterV2, atLeastOnce()).setErrorMessageState();
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));

        veridyStackEntry();
    }

    @Test
    public void processResponseConsumerRecordKeyNotFoundWithStack() {
        PowerMockito.when(prefixLookupManager.getMsgHandlerPrefix(anyString(), anyString(), anyString(),
                anyString(), any(MPFMessageClass.class), anyBoolean())).thenReturn(
                Single.error(new KeyNotFoundException("Key not found")));
        Message message = ((Message) adapterV2.getMessage()).withMessageClass(MPFMessageClass.DECIDER_RESPONSE);
        String parentId = "parent-id";
        message.setStack(List.of(new MessageStackEntry().withMessageProcessingId(parentId)
                .withMessageType(DECIDER_MESSAGE_TYPE).withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                .withDataspace(DATASPACE).withOwnerId(OWNER_ID).withApplicationOwnerId(OWNER_ID)
                .withS3VersionId(VERSION_ID).withOriginatingTLRegion(CURRENT_TL_REGION)));
        spiedController.processConsumerRecord(getMockMessageHolderV2(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2, atLeastOnce()).retrievePayload();
        verify(adapterV2).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(adapterV2).setMessageStateInMemcached();
        verify(adapterV2, atLeastOnce()).setErrorMessageState();
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processConsumerRecordWithBatchProcessingSuccess_v2() {
        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());
        spiedController.processConsumerRecordWithBatchProcessing(getMockMessageHolderV2(), offsetTracker,
                       "consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(offsetTracker).updateRecordWithMessageId(any(KafkaConsumerRecord.class), any(Pair.class));
        verify(adapterV2).shouldMessageBeSkipped(eq(true));
        verify(adapterV2).retrievePayload();
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(offsetTracker).setMessageAdapterOnMessageTracker(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processConsumerRecordWithBatchProcessingPublishingErrorUnableToPublishToDLQ() {
        when(adapterV2.createKafkaMessages(anyMap(), any(MPFKafkaConfig.class)))
                .thenReturn(Single.error(new CompositeException(new KeyNotFoundException("Topic not found"),
                        new MPFBadRequestException("Topic not found"))));

        when(adapterV2.uploadMessagesToS3(anyList()))
                .thenReturn(Single.just(Map.of("id", new Message())));
        adapterV2.getModuleContext().getConfigMap().put(IS_RETRYABLE_BY_DEFAULT, "true");
        spiedController.processConsumerRecordWithBatchProcessing(getMockMessageHolderV2(),
                        offsetTracker,"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertError(MPFPostProcessingException.class);
        verify(adapterV2).retrievePayload();
        verify(adapterV2, times(2)).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2, times(2)).uploadMessagesToS3(anyList());
        verify(offsetTracker).updateRecordWithMessageId(any(KafkaConsumerRecord.class), any(Pair.class));
        verify(adapterV2, times(2)).setErrorMessageState();
        verify(adapterV2, never()).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        verify(kafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(offsetTracker, never()).postMessageProcessing(any(KafkaConsumerRecord.class), anyBoolean());
    }

    @Test
    public void processConsumerRecordBatchProcessingProcessMessageS3ThrottlingException() {
        doReturn(Single.error(getMockS3ThrottlingException()))
                .when(adapterV2).processMessage(any(MPFPayloadBase.class), any(TLMessageProcessor.class));
        KafkaConsumerRecord<String, String> record = getMockMessageHolderV2().getConsumerRecord();
        doReturn(Single.just(new Message())).when(adapterV2)
                .updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        spiedController.processConsumerRecordWithBatchProcessing(new MessageHolder(record), offsetTracker,
                       "consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertError(S3Exception.class);

        verify(offsetTracker).updateRecordWithMessageId(any(KafkaConsumerRecord.class), any(Pair.class));
        verify(adapterV2).retrievePayload();
        verify(adapterV2, never()).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        verify(adapterV2, never()).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2, never()).uploadMessagesToS3(anyList());
        verify(adapterV2, times(1)).setErrorMessageState();
        verify(offsetTracker, times(1)).setMessageAdapterOnMessageTracker(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
        verify(kafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(offsetTracker, never()).postMessageProcessing(any(KafkaConsumerRecord.class), anyBoolean());
    }

    @Test
    public void processConsumerRecordBatchProcessingRetrievePayloadS3ThrottlingException() {
        when(adapterV2.retrievePayload()).thenReturn(Completable.error(getMockS3ThrottlingException()));
        KafkaConsumerRecord<String, String> record = getMockMessageHolderV2().getConsumerRecord();
        spiedController.processConsumerRecordWithBatchProcessing(new MessageHolder(record), offsetTracker,"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertError(S3Exception.class);

        verify(offsetTracker).updateRecordWithMessageId(any(KafkaConsumerRecord.class), any(Pair.class));
        verify(adapterV2).retrievePayload();
        verify(adapterV2, never()).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2, never()).uploadMessagesToS3(anyList());
        verify(adapterV2).setErrorMessageState();
        verify(offsetTracker).setMessageAdapterOnMessageTracker(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
        verify(kafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(offsetTracker, never()).postMessageProcessing(any(KafkaConsumerRecord.class), anyBoolean());
    }

    @Test
    public void processConsumerRecordWithBatchProcessingKeyNotFoundNoStack() {
        PowerMockito.when(prefixLookupManager.getMsgHandlerPrefix(anyString(), anyString(), anyString(),
                anyString(), any(MPFMessageClass.class), anyBoolean())).thenReturn(
                Single.error(new KeyNotFoundException("Key not found")));
        spiedController.processConsumerRecordWithBatchProcessing(getMockMessageHolderV2(), offsetTracker,
                       "consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(offsetTracker).updateRecordWithMessageId(any(KafkaConsumerRecord.class), any(Pair.class));
        verify(adapterV2).retrievePayload();
        verify(adapterV2, never()).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(s3UploadCaptor.capture());
        verify(offsetTracker).setMessageAdapterOnMessageTracker(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));

        verifyTimerMessageUpload();
    }

    @Test
    public void processConsumerRecordWithBatchProcessingRetryableTLRedisClientNoStack() {
        PowerMockito.when(prefixLookupManager.getMsgHandlerPrefix(anyString(), anyString(), anyString(),
                anyString(), any(MPFMessageClass.class), anyBoolean())).thenReturn(
                Single.error(new TLRedisClientException("Oops")));
        Map<String, Object> configMap = moduleContext.getConfigMap();
        configMap.put(IS_RETRYABLE_BY_DEFAULT, true);
        spiedController.processConsumerRecordWithBatchProcessing(getMockMessageHolderV2(), offsetTracker,
                       "consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(offsetTracker).updateRecordWithMessageId(any(KafkaConsumerRecord.class), any(Pair.class));
        verify(adapterV2).retrievePayload();
        verify(adapterV2, never()).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(adapterV2).setErrorMessageState();
        verify(offsetTracker).setMessageAdapterOnMessageTracker(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processConsumerRecordWithBatchProcessingKeyNotFoundWithStack() {
        PowerMockito.when(prefixLookupManager.getMsgHandlerPrefix(anyString(), anyString(), anyString(),
                anyString(), any(MPFMessageClass.class), anyBoolean())).thenReturn(
                Single.error(new KeyNotFoundException("Key not found")));
        Message message = (Message) adapterV2.getMessage();
        when(mpfs3Helper.getAndDecodeS3File(anyString(), any(ContextLogger.class)))
                .thenReturn(Single.just(message));
        message.setStack(List.of(new MessageStackEntry().withMessageProcessingId("id")
                        .withMessageType(DECIDER_MESSAGE_TYPE).withMessageService(DECIDER_MESSAGE_SERVICE_ONE)
                        .withDataspace(DATASPACE).withOwnerId(OWNER_ID).withApplicationOwnerId(OWNER_ID)
                        .withS3VersionId(VERSION_ID).withOriginatingTLRegion(CURRENT_TL_REGION)));
        spiedController.processConsumerRecordWithBatchProcessing(getMockMessageHolderV2(), offsetTracker,
                       "consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(offsetTracker).updateRecordWithMessageId(any(KafkaConsumerRecord.class), any(Pair.class));
        verify(adapterV2).retrievePayload();
        verify(adapterV2, never()).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(s3UploadCaptor.capture());
        verify(adapterV2).setErrorMessageState();
        verify(offsetTracker).setMessageAdapterOnMessageTracker(any(KafkaConsumerRecord.class), any(MessageAdapter.class));
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));

        veridyStackEntry();
    }

    @Test
    public void processConsumerRecordSuccess_v2WithAdditionalFields() {
        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());
        spiedController.processConsumerRecord(new MessageHolder(getMockKafkaConsumerRecordAdditionalFieldsV2()),
                       "consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processErrorMessageSuccess_v2() {
        mockErrorAdapterV2();
        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());
        when(adapterV2.getMessageClass()).thenReturn(MPFMessageClass.ERROR_RESPONSE);
        when(adapterV2.getDefaultMessageHandlerOwner()).thenReturn(OWNER_ID_2);
        spiedController.processConsumerRecord(getMockMessageHolderErrorMessageV2(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2, atLeastOnce()).getDefaultMessageHandlerOwner();
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processTransactionWorkflowErrorMessageSuccess_v2() {
        mockErrorAdapterV2();
        doReturn("transactionWorkflowMessageService").when(adapterV2).getMessageService();
        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());
        when(adapterV2.getMessageClass()).thenReturn(MPFMessageClass.ERROR_RESPONSE);
        when(adapterV2.getDefaultMessageHandlerOwner()).thenReturn(OWNER_ID_2);
        spiedController.processConsumerRecord(getMockMessageHolderErrorMessageV2(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2, atLeastOnce()).getDefaultMessageHandlerOwner();
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processErrorMessageHandlerFallBackFailure_v2() {
        mockErrorAdapterV2();
        PowerMockito.when(prefixLookupManager.getErrorMsgHandlerPrefix(anyString(), anyString(), anyString(),
                anyString(), anyString(), anyBoolean())).thenReturn(
                Single.just(Pair.of("badPrefix", "ownerId")));
        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());
        when(adapterV2.getMessageClass()).thenReturn(MPFMessageClass.ERROR_RESPONSE);
        when(adapterV2.getDefaultMessageHandlerOwner()).thenReturn(OWNER_ID_2);
        spiedController.processConsumerRecord(getMockMessageHolderErrorMessageV2(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2, atLeastOnce()).getDefaultMessageHandlerOwner();
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(prefixLookupManager).getErrorMsgHandlerPrefix(anyString(), anyString(), anyString(),
                anyString(), anyString(), anyBoolean());
        verify(adapterV2, never()).processMessage(any(), eq(dnpBaseDeciderErrorMessageProcessorV2));
    }

    @Test
    public void processConsumerRecord_SkipMessage_messageServiceNotExist() {
        doReturn("wrong-message-service").when(adapterV2).getMessageService();
        doReturn("another-app").when(adapterV2).getAppNameFromService();
        spiedController.processConsumerRecord(getMockMessageHolderRecord(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2, never()).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2, never()).uploadMessagesToS3(anyList());
        verify(kafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processConsumerRecord_DoNotSkipMessage_messageServiceNotExist() {
        doReturn("wrong-message-service").when(adapterV2).getMessageService();
        spiedController.processConsumerRecord(getMockMessageHolderRecord(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(s3UploadCaptor.capture());
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));

        verifyTimerMessageUpload();
    }

    @Test
    public void processConsumerRecord_SkipMessage_FactMissingService() {
        doReturn("").when(adapterV2).getMessageService();
        doReturn(MPFMessageClass.FACT).when(adapterV2).getMessageClass();
        spiedController.processConsumerRecord(getMockMessageHolderRecord(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2, never()).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2, never()).uploadMessagesToS3(anyList());
        verify(kafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processConsumerRecord_SkipMessage_MissingS3MessageFile() {
        mockErrorAdapterV2();
        ((Message) adapterV2.getMessage()).setS3MessageFile("");
        when(adapterV2.getMessageClass()).thenReturn(MPFMessageClass.ERROR_RESPONSE);
        spiedController.processConsumerRecord(getMockMessageHolderV2(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2, never()).processMessage(any(MPFPayloadBase.class), any(TLMessageProcessor.class));
        verify(adapterV2, never()).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2, never()).uploadMessagesToS3(anyList());
        verify(kafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processConsumerRecord_SkipMessage_NotTargetApp() {
        doReturn(MPFMessageClass.FACT).when(adapterV2).getMessageClass();
        MessageHolder holder = getMockMessageHolderRecord();
        holder.getConsumerRecord().getDelegate().record().headers().add(MPF_TARGET_APP_HEADER, "not-target-app".getBytes());
        spiedController.processConsumerRecord(holder,"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2, never()).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2, never()).uploadMessagesToS3(anyList());
        verify(adapterV2).setSkipMessage(eq(true));
        verify(adapterV2).shouldMessageBeSkipped();
        verify(kafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processConsumerRecord_SkipMessage_TargetApp() {
        doReturn(MPFMessageClass.FACT).when(adapterV2).getMessageClass();
        MessageHolder holder = getMockMessageHolderRecord();
        holder.getConsumerRecord().getDelegate().record().headers().add(MPF_TARGET_APP_HEADER, APP_NAME.getBytes());
        spiedController.processConsumerRecord(holder,"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(adapterV2, never()).setSkipMessage(eq(true));
        verify(adapterV2).shouldMessageBeSkipped();
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void throttleSuccessTest() {
        MessageHolder consumerRecord = getMockMessageHolderRecord();
        MessageHolder consumerRecord2 = getMockMessageHolderRecord();
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(Math.round(Runtime.getRuntime().maxMemory() * 0.2));
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any()))
                // First iteration one is let through, one is not
                .thenReturn(false)
                .thenReturn(true)
                // Second iteration, remaining record is not let through
                .thenReturn(false)
                // Final iteration record is let through
                .thenReturn(true);
        spiedController.processConsumerRecord(consumerRecord,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertError(MPFWaitCycleException.class);
        assertEquals("1", getWaitCycleHeaderValue(consumerRecord.getConsumerRecord()));
        verify(waitCycleCounter, times(1)).increment();
        spiedController.processConsumerRecord(consumerRecord2,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertComplete();
        assertNull(getWaitCycleHeaderValue(consumerRecord2.getConsumerRecord()));
        spiedController.processConsumerRecord(consumerRecord,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertError(MPFWaitCycleException.class);
        assertEquals("2", getWaitCycleHeaderValue(consumerRecord.getConsumerRecord()));
        verify(waitCycleCounter, times(2)).increment();
        spiedController.processConsumerRecord(consumerRecord,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertComplete();
        assertEquals("2", getWaitCycleHeaderValue(consumerRecord.getConsumerRecord()));
        verify(waitCycleCounter, times(2)).increment();
        verify(waitCycleExceededCounter, times(0)).increment();
        verify(messageOverMemoryLimitCounter, times(0)).increment();
        verify(msgPipelineManagerRegistry, times(4)).removeMessageFromQueue(anyString());
        verify(msgPipelineManagerRegistry, times(4)).checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any());
    }

    /**
     * Ensure that the throttling respects the configured maxWaitCycles setting which is set to 6 in the above
     * beforeEach section.
     */
    @Test
    public void throttleSuccessTest_MaxWaitCycles() {
        MessageHolder consumerRecord = getMockMessageHolderRecord();
        MessageHolder consumerRecord2 = getMockMessageHolderRecord();
        MessageHolder consumerRecord3 = getMockMessageHolderRecord();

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
        when(pipeline.getMaxWaitCycles()).thenReturn(6);
        // first iteration
        spiedController.processConsumerRecord(consumerRecord,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertError(MPFWaitCycleException.class);
        spiedController.processConsumerRecord(consumerRecord2,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertComplete();
        spiedController.processConsumerRecord(consumerRecord3,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertError(MPFWaitCycleException.class);
        verify(messageSizeSummary, times(1)).record(anyDouble());
        verify(consumerCounter, times(3)).increment();
        verify(waitCycleCounter, times(2)).increment();
        assertEquals("1", getWaitCycleHeaderValue(consumerRecord.getConsumerRecord()));
        assertNull(getWaitCycleHeaderValue(consumerRecord2.getConsumerRecord()));
        assertEquals("1", getWaitCycleHeaderValue(consumerRecord3.getConsumerRecord()));
        // second iteration
        spiedController.processConsumerRecord(consumerRecord,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertComplete();
        spiedController.processConsumerRecord(consumerRecord3,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertError(MPFWaitCycleException.class);
        verify(messageSizeSummary, times(2)).record(anyDouble());
        verify(waitCycleCounter, times(3)).increment();
        assertEquals("1", getWaitCycleHeaderValue(consumerRecord.getConsumerRecord()));
        assertEquals("2", getWaitCycleHeaderValue(consumerRecord3.getConsumerRecord()));
        // iterations 3-7
        spiedController.processConsumerRecord(consumerRecord3,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertError(MPFWaitCycleException.class);
        spiedController.processConsumerRecord(consumerRecord3,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertError(MPFWaitCycleException.class);
        spiedController.processConsumerRecord(consumerRecord3,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertError(MPFWaitCycleException.class);
        spiedController.processConsumerRecord(consumerRecord3,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertError(MPFWaitCycleException.class);
        verify(adapterV2, never()).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        assertEquals("6", getWaitCycleHeaderValue(consumerRecord3.getConsumerRecord()));
        verify(waitCycleCounter, times(7)).increment();
        spiedController.processConsumerRecord(consumerRecord3,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertComplete();
        assertEquals("6", getWaitCycleHeaderValue(consumerRecord3.getConsumerRecord()));
        verify(messageSizeSummary, times(3)).record(anyDouble());
        verify(consumerCounter, times(3)).increment();
        verify(waitCycleCounter, times(7)).increment();
        verify(waitCycleExceededCounter, times(1)).increment();
        verify(messageOverMemoryLimitCounter, times(0)).increment();
        verify(msgPipelineManagerRegistry, times(10)).removeMessageFromQueue(anyString());
        verify(adapterV2).updateAndReturnMessageForError(any(MPFMaxWaitCyclesExceededException.class), any(MPFKafkaConfig.class));
        verify(msgPipelineManagerRegistry, times(10)).checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any());
    }

    @Test
    public void throttleWaitCyclesExceededTest() {
        MessageHolder consumerRecord = getMockMessageHolderRecord();
        MessageHolder consumerRecord2 = getMockMessageHolderRecord();
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(Math.round(Runtime.getRuntime().maxMemory() * 0.2));
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any())).thenReturn(false);
        int waitCycles = 4;
        when(pipeline.getMaxWaitCycles()).thenReturn(waitCycles);
        for (int i = 0; i < waitCycles; i++) {
            spiedController.processConsumerRecord(consumerRecord,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertError(MPFWaitCycleException.class);
            spiedController.processConsumerRecord(consumerRecord2,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertError(MPFWaitCycleException.class);
        }
        verify(consumerCounter, times(2)).increment();
        verify(messageSizeSummary, never()).record(anyDouble());
        verify(adapterV2, never()).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        spiedController.processConsumerRecord(consumerRecord,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertComplete();
        spiedController.processConsumerRecord(consumerRecord2,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertComplete();
        verify(messageSizeSummary, times(2)).record(anyDouble());
        verify(consumerCounter, times(2)).increment();
        verify(waitCycleCounter, times(8)).increment();
        verify(waitCycleExceededCounter, times(2)).increment();
        verify(messageOverMemoryLimitCounter, times(0)).increment();
        verify(msgPipelineManagerRegistry, times(10)).removeMessageFromQueue(anyString());
        verify(adapterV2, times(2)).updateAndReturnMessageForError(any(MPFMaxWaitCyclesExceededException.class), any(MPFKafkaConfig.class));
        verify(msgPipelineManagerRegistry, times(10)).checkAndUpdateSize(anyLong(), anyString(),
                any(ContextLogger.class), any());
    }

    @Test
    public void throttleWaitCyclesExceededBatchTest() {
        MessageHolder consumerRecord = getMockMessageHolderRecord();
        MessageHolder consumerRecord2 = getMockMessageHolderRecord();
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(Math.round(Runtime.getRuntime().maxMemory() * 0.2));
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any())).thenReturn(false);
        int waitCycles = 4;
        when(pipeline.getMaxWaitCycles()).thenReturn(waitCycles);
        for (int i = 0; i < waitCycles; i++) {
            spiedController.processConsumerRecordWithBatchProcessing(consumerRecord, offsetTracker,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertError(MPFWaitCycleException.class);
            spiedController.processConsumerRecordWithBatchProcessing(consumerRecord2, offsetTracker,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertError(MPFWaitCycleException.class);
        }
        verify(consumerCounter, times(2)).increment();
        verify(messageSizeSummary, never()).record(anyDouble());
        verify(adapterV2, never()).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        spiedController.processConsumerRecordWithBatchProcessing(consumerRecord, offsetTracker,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertComplete();
        spiedController.processConsumerRecordWithBatchProcessing(consumerRecord2, offsetTracker,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertComplete();
        verify(messageSizeSummary, times(2)).record(anyDouble());
        verify(consumerCounter, times(2)).increment();
        verify(waitCycleCounter, times(8)).increment();
        verify(waitCycleExceededCounter, times(2)).increment();
        verify(messageOverMemoryLimitCounter, times(0)).increment();
        verify(msgPipelineManagerRegistry, times(10)).removeMessageFromQueue(anyString());
        verify(adapterV2, times(2)).updateAndReturnMessageForError(any(MPFMaxWaitCyclesExceededException.class), any(MPFKafkaConfig.class));
        verify(msgPipelineManagerRegistry, times(10)).checkAndUpdateSize(anyLong(), anyString(),
                any(ContextLogger.class), any());
        verify(offsetTracker, times(2)).setHandlers(any(), eq(Map.of()));
        verify(offsetTracker, times(2)).postMessageProcessing(any(), eq(true));
    }

    @Test
    public void throttleWaitCyclesExceededWithCallerTest() {
        Message message = createMockDeciderMessage(contextLogger)
                .withStepName("a".repeat(20000))
                .withTotalMessageSize(500L);
        MessageHolder consumerRecord = getMockMessageHolderV2(message);
        mockAdapter(consumerRecord.getConsumerRecord());
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(Math.round(Runtime.getRuntime().maxMemory() * 0.2));
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any())).thenReturn(false);
        int waitCycles = 4;
        when(pipeline.getMaxWaitCycles()).thenReturn(waitCycles);
        for (int i = 0; i < waitCycles; i++) {
            spiedController.processConsumerRecord(consumerRecord,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertError(MPFWaitCycleException.class);
        }
        verify(consumerCounter, times(1)).increment();
        verify(messageSizeSummary, never()).record(anyDouble());
        verify(adapterV2, never()).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        spiedController.processConsumerRecord(consumerRecord,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertComplete();
        verify(messageSizeSummary, times(1)).record(anyDouble());
        verify(consumerCounter, times(1)).increment();
        verify(waitCycleCounter, times(4)).increment();
        verify(waitCycleExceededCounter, times(1)).increment();
        verify(messageOverMemoryLimitCounter, times(0)).increment();
        verify(msgPipelineManagerRegistry, times(5)).removeMessageFromQueue(anyString());
        verify(adapterV2, times(1)).updateAndReturnMessageForError(any(MPFMaxWaitCyclesExceededException.class), any(MPFKafkaConfig.class));
        verify(msgPipelineManagerRegistry, times(5)).checkAndUpdateSize(anyLong(), anyString(),
                any(ContextLogger.class), any());
        verify(adapterV2, times(1)).setMessageStateInMemcached();
        verify(adapterV2, times(1)).setErrorMessageState();
        verify(adapterV2, times(1)).uploadMessagesToS3(anyList());
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void throttleMessageTooBigForAllocationTest() {
        MessageHolder consumerRecord = getMockMessageHolderRecord();
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(1L);
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any())).thenReturn(false);

        spiedController.processConsumerRecord(consumerRecord,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertComplete();
        verify(adapterV2).updateAndReturnMessageForError(any(MPFMessageTooLargeException.class), any(MPFKafkaConfig.class));
        verify(msgPipelineManagerRegistry, times(1)).checkAndUpdateSize(anyLong(), anyString(),
                any(ContextLogger.class), any());
        verify(consumerCounter, times(1)).increment();
        verify(waitCycleCounter, times(0)).increment();
        verify(waitCycleExceededCounter, times(0)).increment();
        verify(messageOverMemoryLimitCounter, times(1)).increment();
        verify(msgPipelineManagerRegistry, times(1)).removeMessageFromQueue(anyString());
    }

    @Test
    public void throttleMessageTooBigForAllocationFailToSendToDlqTest() {
        when(adapterV2.createKafkaMessages(anyMap(), any(MPFKafkaConfig.class)))
                .thenReturn(Single.error(new CompositeException(new KeyNotFoundException("Topic not found"),
                        new MPFBadRequestException("Topic not found"))))
                .thenReturn(Single.just(
                        List.of(KafkaOutboundMessageWrapper.builder()
                                .withTopicName("topicName")
                                .withKafkaMessageJson("kafkaMessageJson")
                                .withMessageType("messageType")
                                .withPauseDuration(0)
                                .withCallingAppName("anApp")
                                .withTotalMessageSize(1023L)
                                .withMessageSizeBucket("10.0 KB - 50.0 KB")
                                .build())));
        MessageHolder consumerRecord = getMockMessageHolderRecord();
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(1L);
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any())).thenReturn(false);

        spiedController.processConsumerRecord(consumerRecord,"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFPostProcessingException.class, EXCEPTION_THROWN_PUBLISHING_MESSAGES);
        verify(adapterV2).updateAndReturnMessageForError(any(MPFMessageTooLargeException.class), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(msgPipelineManagerRegistry, times(1)).checkAndUpdateSize(anyLong(), anyString(),
                any(ContextLogger.class), any());
        verify(consumerCounter, times(1)).increment();
        verify(waitCycleCounter, times(0)).increment();
        verify(waitCycleExceededCounter, times(0)).increment();
        verify(messageOverMemoryLimitCounter, times(1)).increment();
        verify(msgPipelineManagerRegistry, times(1)).removeMessageFromQueue(anyString());
    }

    @Test
    public void retryableErrorSendingMessageToDlq() {
        when(adapterV2.processMessage(any(MPFPayloadBase.class), any(TLMessageProcessor.class)))
                .thenReturn(Single.error(new NonRetryableException("Error processing record")));
        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.error(new RetryableException("Error publishing to DLQ")));
        MessageHolder consumerRecord = getMockMessageHolderRecord();
        spiedController.processConsumerRecord(consumerRecord,"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertFailureAndMessage(MPFPostProcessingException.class, EXCEPTION_THROWN_PUBLISHING_MESSAGES);
        verify(adapterV2).updateAndReturnMessageForError(any(NonRetryableException.class), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(msgPipelineManagerRegistry, times(1)).checkAndUpdateSize(anyLong(), anyString(),
                any(ContextLogger.class), any());
        verify(consumerCounter, times(1)).increment();
    }

    @Test
    public void retryableErrorPublishingMessageAndTimerForRetry() {
        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.error(new RetryableException("Error publishing to Message")))
                .thenReturn(Completable.error(new RetryableException("Error publishing to Timer")))
                .thenReturn(Completable.complete());
        MessageHolder consumerRecord = getMockMessageHolderRecord();
        consumerRecord.getConsumerRecord().getDelegate().record().headers()
                .add(new RecordHeader(RECEIVE_COUNT_HEADER, String.valueOf(2).getBytes(StandardCharsets.UTF_8)));
        ActionFetchAppMessageInfoMessagePipelineTypeDef mockConfig = mock(ActionFetchAppMessageInfoMessagePipelineTypeDef.class);
        when(pipeline.getConfig()).thenReturn(mockConfig);
        when(mockConfig.getMpfSqsConfiguration()).thenReturn(new MpfSqsConfigurationTypeDefinition().withMpfSqsRetries(3));
        spiedController.processConsumerRecord(consumerRecord,"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertComplete();
        verify(adapterV2).updateAndReturnMessageForError(any(MPFPostProcessingException.class), any(MPFKafkaConfig.class));
        verify(adapterV2, times(3)).uploadMessagesToS3(anyList());
        verify(adapterV2, times(3)).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(msgPipelineManagerRegistry, times(1)).checkAndUpdateSize(anyLong(), anyString(),
                any(ContextLogger.class), any());
        verify(consumerCounter, times(1)).increment();
    }

    @Test
    public void throttleMessageTooBigForAllocationWithCallerTest() {
        Message message = createMockDeciderMessage(contextLogger)
                .withStepName("a".repeat(20000))
                .withTotalMessageSize(500L);
        MessageHolder consumerRecord = getMockMessageHolderV2(message);
        mockAdapter(consumerRecord.getConsumerRecord());

        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(1L);
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any())).thenReturn(false);

        spiedController.processConsumerRecord(consumerRecord,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertComplete();
        verify(adapterV2).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        verify(adapterV2).setMessageStateInMemcached();
        verify(adapterV2).setErrorMessageState();
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(msgPipelineManagerRegistry, times(1)).checkAndUpdateSize(anyLong(), anyString(),
                any(ContextLogger.class), any());
        verify(consumerCounter, times(1)).increment();
        verify(waitCycleCounter, times(0)).increment();
        verify(waitCycleExceededCounter, times(0)).increment();
        verify(messageOverMemoryLimitCounter, times(1)).increment();
        verify(msgPipelineManagerRegistry, times(1)).removeMessageFromQueue(anyString());
    }

    @Test
    public void throttleMessageTooBigForAllocationWithCallerBatchTest() {
        Message message = createMockDeciderMessage(contextLogger)
                .withStepName("a".repeat(20000))
                .withTotalMessageSize(500L);
        MessageHolder consumerRecord = getMockMessageHolderV2(message);
        mockAdapter(consumerRecord.getConsumerRecord());

        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(1L);
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any())).thenReturn(false);

        spiedController.processConsumerRecordWithBatchProcessing(consumerRecord, offsetTracker,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertComplete();
        verify(adapterV2).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));
        verify(adapterV2).setMessageStateInMemcached();
        verify(adapterV2).setErrorMessageState();
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(offsetTracker).setHandlers(any(), eq(Map.of()));
        verify(offsetTracker).postMessageProcessing(any(), eq(true));
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
        verify(msgPipelineManagerRegistry, times(1)).checkAndUpdateSize(anyLong(), anyString(),
                any(ContextLogger.class), any());
        verify(consumerCounter, times(1)).increment();
        verify(waitCycleCounter, times(0)).increment();
        verify(waitCycleExceededCounter, times(0)).increment();
        verify(messageOverMemoryLimitCounter, times(1)).increment();
        verify(msgPipelineManagerRegistry, times(1)).removeMessageFromQueue(anyString());
    }

    @Test
    public void throttleOptOutDefaultGroup() {
        Set<String> optOuts = new HashSet<>();
        optOuts.add(DEFAULT_PARTITION_GROUP);
        when(pipeline.getPartitionGroupOptOutsForTopic(anyString())).thenReturn(Optional.of(optOuts));
        KafkaConsumerRecord<String, String> consumerRecord =
                MPFKafkaConsumerTest.getMockKafkaConsumerRecord(new PartitionGroupConfiguration().withPartitionGroupName("PG1"));
        MessageHolder consumerRecord2 = getMockMessageHolderRecord();
        spiedController.processConsumerRecord(new MessageHolder(consumerRecord), "consumerClientId", "consumerBatchId").test().awaitCount(1).assertComplete();
        spiedController.processConsumerRecord(consumerRecord2, "consumerClientId", "consumerBatchId").test().awaitCount(1).assertComplete();
        verify(messageSizeSummary, times(2)).record(anyDouble());
        verify(consumerCounter, times(2)).increment();
        // First record with PG1 will be throttled, second record without group specified will be because default group is opted out
        verify(msgPipelineManagerRegistry, times(1)).checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any());
    }

    @Test
    public void throttleOptOutAllPgs() {
        when(pipeline.getPartitionGroupOptOutsForTopic(anyString())).thenReturn(Optional.of(new HashSet<>()));
        MessageHolder consumerRecord = getMockMessageHolderRecord();
        MessageHolder consumerRecord2 = getMockMessageHolderRecord();
        spiedController.processConsumerRecord(consumerRecord,"consumerClientId", "consumerBatchId")
                .andThen(spiedController.processConsumerRecord(consumerRecord2,"consumerClientId", "consumerBatchId"))
                .test().awaitCount(1).assertComplete();

        verify(msgPipelineManagerRegistry, never()).checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any());
        verify(messageSizeSummary, times(2)).record(anyDouble());
        verify(consumerCounter, times(2)).increment();
        // once on init
        verify(msgPipelineManagerRegistry).getMaxConfiguredMemory();
    }

    @Test
    public void throttleOptOutPgExists() {
        verify(msgPipelineManagerRegistry).getMaxConfiguredMemory();

        Set<String> optOuts = new HashSet<>();
        optOuts.add("PG1");
        when(pipeline.getPartitionGroupOptOutsForTopic(anyString())).thenReturn(Optional.of(optOuts));
        KafkaConsumerRecord<String, String> consumerRecord =
                MPFKafkaConsumerTest.getMockKafkaConsumerRecord(new PartitionGroupConfiguration().withPartitionGroupName("PG1"));
        MessageHolder consumerRecord2 = getMockMessageHolderRecord();
        spiedController.processConsumerRecord(new MessageHolder(consumerRecord),"consumerClientId", "consumerBatchId")
                .andThen(spiedController.processConsumerRecord(consumerRecord2,"consumerClientId", "consumerBatchId"))
                .test().awaitCount(1).assertComplete();

        verify(msgPipelineManagerRegistry, times(1)).checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any());
        verify(msgPipelineManagerRegistry, times(1)).getMaxConfiguredMemory();
        verify(messageSizeSummary, times(2)).record(anyDouble());
        verify(consumerCounter, times(2)).increment();
    }

    private String getWaitCycleHeaderValue(KafkaConsumerRecord<String, String> consumerRecord) {
        if (doesConsumerRecordContainHeader(consumerRecord, MPFKafkaConsumer.WAIT_CYCLE_HEADER)) {
            return new String(consumerRecord.getDelegate().record().headers().lastHeader(MPFKafkaConsumer.WAIT_CYCLE_HEADER).value());
        }
        return null;
    }

    @Test
    public void incrementConsumerPartitionCounter() {
        Whitebox.setInternalState(spiedController, "defaultMetricRegistry", metricRegistry);
        MessageHolder consumerRecord = getMockMessageHolderRecord();
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(Math.round(Runtime.getRuntime().maxMemory() * 0.2));
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any()))
                .thenReturn(true);
        spiedController.processConsumerRecord(consumerRecord,"consumerClientId", "consumerBatchId").test().awaitCount(1).assertComplete();
        verify(adapterV2, never()).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));

        verify(metricRegistry).counter(eq(MPFKafkaConsumer.class), eq(MESSAGE_CONSUMER_PARTITION_COUNTER), eq(List.of(
                Pair.of(MESSAGE_CONSUMER_GROUP_NAME_TAG, "ConsumerGroupName"),
                Pair.of(MESSAGE_TOPIC_NAME_TAG, TOPIC),
                Pair.of(MESSAGE_PARTITION_GROUP_NAME_TAG, DEFAULT_PARTITION_GROUP),
                Pair.of(MESSAGE_PARTITION_NUMBER_TAG, String.valueOf(0)))));
        verify(consumerCounter).increment();
        verify(messageSizeSummary).record(anyDouble());
    }

    @Test
    public void incrementConsumerPartitionCounterNullPartitionGroup() {
        KafkaConsumerRecord<String, String> consumerRecord =
                MPFKafkaConsumerTest.getMockKafkaConsumerRecords(null, false).recordAt(0);
        when(msgPipelineManagerRegistry.getMaxConfiguredMemory()).thenReturn(Math.round(Runtime.getRuntime().maxMemory() * 0.2));
        when(msgPipelineManagerRegistry.checkAndUpdateSize(anyLong(), anyString(), any(ContextLogger.class), any()))
                .thenReturn(true);
        spiedController.processConsumerRecord(new MessageHolder(consumerRecord),"consumerClientId", "consumerBatchId").test().awaitCount(1).assertComplete();
        verify(adapterV2, never()).updateAndReturnMessageForError(any(Throwable.class), any(MPFKafkaConfig.class));

        verify(metricRegistry).counter(eq(MPFKafkaConsumer.class), eq(MESSAGE_CONSUMER_PARTITION_COUNTER), eq(List.of(
                Pair.of(MESSAGE_CONSUMER_GROUP_NAME_TAG, "ConsumerGroupName"),
                Pair.of(MESSAGE_TOPIC_NAME_TAG, TOPIC),
                Pair.of(MESSAGE_PARTITION_GROUP_NAME_TAG, "null"),
                Pair.of(MESSAGE_PARTITION_NUMBER_TAG, String.valueOf(0)))));
        verify(consumerCounter).increment();
        verify(messageSizeSummary).record(anyDouble());
    }

    @Test
    public void processConsumerRecord_EmptyOutgoingMessages() {
        doReturn(Single.just(new ArrayList<>())).when(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        spiedController.processConsumerRecord(getMockMessageHolderRecord(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(kafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processConsumerRecord_ErrorTypeOutgoingMessage() {
        List<KafkaOutboundMessageWrapper> retVal = List.of(KafkaOutboundMessageWrapper.builder()
                .withTopicName("")
                .withKafkaMessageJson(Json.encode(getPayload(contextLogger, new MPFBaseUtil.MessagePayload(),
                        "Decider createStartMessageInternal", null)))
                .withMessageType(MPF_DECIDER_ERROR_MESSAGE_TYPE)
                .withPauseDuration(0)
                .withCallingAppName("anApp")
                .withTotalMessageSize(1023L)
                .withMessageSizeBucket("10.0 KB - 50.0 KB")
                .build());
        doReturn(Single.just(retVal)).when(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        doReturn(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getApplicationName()))
                .when(adapterV2).getMessageType();
        spiedController.processConsumerRecord(getMockMessageHolderRecord(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(kafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processConsumerRecord_NoDLQOutgoingMessage() {
        when(adapterV2.getMessageType())
                .thenReturn(MPFErrorHandlingUtil.getErrorMessageTypeFQN(moduleContext.getApplicationName()));
        List<KafkaOutboundMessageWrapper> retVal = List.of(KafkaOutboundMessageWrapper.builder()
                .withTopicName("")
                .withKafkaMessageJson(Json.encode(getPayload(contextLogger, new MPFBaseUtil.MessagePayload(),
                        "Decider createStartMessageInternal", null)))
                .withMessageType(MPF_DECIDER_ERROR_MESSAGE_TYPE)
                .withPauseDuration(0)
                .withCallingAppName("anApp")
                .withTotalMessageSize(1023L)
                .withMessageSizeBucket("10.0 KB - 50.0 KB")
                .build());
        doReturn(Single.just(retVal)).when(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        spiedController.processConsumerRecord(getMockMessageHolderV2(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(kafkaProducer, never()).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void includePrefixForFqnForTransactionWorkflow_prefixTest() {
        spiedController.getFqnForDefaultHandler(adapterV2)
                .test()
                .awaitCount(1)
                .assertValue(rsp ->
                    StringUtils.equals(rsp.getLeft(), "app-name:decider-service:v1:app-name:decider:v1")
                );
    }

    @Test
    public void processConsumerRecord_DontSkipMessage_messageServiceForTransactionWorkflowExistsNotDefinedInApp() {
        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());
        doReturn(MOCK_TRANSACTION_SERVICE_FQN).when(adapterV2).getMessageService();
        doReturn(MPFMessageClass.TRANSACTION_REQUEST).when(adapterV2).getMessageClass();
        spiedController.processConsumerRecord(getMockMessageHolderTransactionWorkflow(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processConsumerRecord_SkipMessage_messageServiceForTransactionWorkflowNotExist() {
        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());
        doReturn(MPFMessageClass.TRANSACTION_REQUEST).when(adapterV2).getMessageClass();
        doReturn("wrong-message-service").when(adapterV2).getMessageService();

        spiedController.processConsumerRecordWithBatchProcessing(getMockMessageHolderTransactionWorkflow(), offsetTracker,"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2, never()).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2, never()).uploadMessagesToS3(anyList());
    }

    @Test
    public void processConsumerRecord_SkipMessage_notFoundMessageServiceForTransactionWorkflow() {
        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());
        doReturn(MPFMessageClass.TRANSACTION_REQUEST).when(adapterV2).getMessageClass();
        doReturn("wrong-message-service").when(adapterV2).getMessageService();
        PowerMockito.when(mpfConfigRetriever.getConfigForTransactionWorkflowMessageServices(any()))
                .thenReturn(Single.just(""));

        spiedController.processConsumerRecordWithBatchProcessing(getMockMessageHolderTransactionWorkflow(), offsetTracker,"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2, never()).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2, never()).uploadMessagesToS3(anyList());
    }

    @Test
    public void processConsumerRecordBatch_SkipMessage_errorRetrievingMessageServiceForTransactionWorkflow() {
        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());
        doReturn(MPFMessageClass.TRANSACTION_REQUEST).when(adapterV2).getMessageClass();
        doReturn("wrong-message-service").when(adapterV2).getMessageService();
        PowerMockito.when(mpfConfigRetriever.getConfigForTransactionWorkflowMessageServices(any()))
                .thenReturn(Single.error(new RedisTimeoutException("Redis is down")));
        doReturn(Single.error(new MPFException("Error"))).when(adapterV2)
                .processMessage(any(MPFPayloadBase.class), any(TLMessageProcessor.class));
        doReturn(Single.just(createMockErrorMessage(contextLogger))).when(adapterV2)
                .updateAndReturnMessageForError(any(MPFException.class), any(MPFKafkaConfig.class));

        spiedController.processConsumerRecordWithBatchProcessing(getMockMessageHolderTransactionWorkflow(), offsetTracker,"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2, never()).retrievePayload();
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(adapterV2).updateAndReturnMessageForError(any(MPFException.class), any(MPFKafkaConfig.class));
        verify(adapterV2, never()).setMessageStateInMemcached();
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void processConsumerRecord_SkipMessage_errorRetrievingMessageServiceForTransactionWorkflow() {
        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());
        doReturn(MPFMessageClass.TRANSACTION_REQUEST).when(adapterV2).getMessageClass();
        doReturn("wrong-message-service").when(adapterV2).getMessageService();
        PowerMockito.when(mpfConfigRetriever.getConfigForTransactionWorkflowMessageServices(any()))
                .thenReturn(Single.error(new RedisTimeoutException("Redis is down")));
        doReturn(Single.error(new MPFException("Error"))).when(adapterV2)
                .processMessage(any(MPFPayloadBase.class), any(TLMessageProcessor.class));
        doReturn(Single.just(createMockErrorMessage(contextLogger))).when(adapterV2)
                .updateAndReturnMessageForError(any(MPFException.class), any(MPFKafkaConfig.class));

        spiedController.processConsumerRecord(getMockMessageHolderTransactionWorkflow(),"consumerClientId", "consumerBatchId")
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(adapterV2, never()).retrievePayload();
        verify(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));
        verify(adapterV2).uploadMessagesToS3(anyList());
        verify(adapterV2).updateAndReturnMessageForError(any(MPFException.class), any(MPFKafkaConfig.class));
        verify(adapterV2).setMessageStateInMemcached();
        verify(kafkaProducer).publishKafkaMessage(any(KafkaOutboundMessageWrapper.class));
    }

    @Test
    public void testTrimMessageHolder() {
        batchController = new MPFBatchController(pipeline, consumerConfig);
        MessageHolder messageHolder = getMessageHolder(TOPIC, 0).withMessageAdapter(adapterV2);

        batchController.trimMessageHolder(messageHolder);
        assertNotNull(messageHolder.getMessageAdapter());

        spiedController.trimMessageHolder(messageHolder);
        assertNull(messageHolder.getMessageAdapter());
    }

    @Test
    public void testGetMessageProcessors() {
        batchController = new MPFBatchController(pipeline, consumerConfig);
        MessageHolder messageHolder = getMessageHolder(TOPIC, 0).withMessageAdapter(adapterV2);

        spiedController.processConsumerRecord(messageHolder, "ccId", "cbId")
                .test().awaitCount(1).assertNoErrors();
        assertTrue(messageHolder.getHandlers().isEmpty());

        batchController.processConsumerRecord(messageHolder, "ccId", "cbId")
                .test().awaitCount(1).assertNoErrors();

        assertFalse(messageHolder.getHandlers().isEmpty());
    }

    @Test
    public void testShouldMessageBeSkipped() {
        batchController = new MPFBatchController(pipeline, consumerConfig);

        spiedController.shouldMessageBeSkipped(adapterV2).test().assertNoErrors();
        verify(adapterV2).shouldMessageBeSkipped();

        batchController.shouldMessageBeSkipped(adapterV2).test().assertNoErrors();
        verify(adapterV2, times(2)).shouldMessageBeSkipped();
    }

    @Test
    public void testGetKafkaMessageNonCoupledRequests() {
        Map<String, MPFPayloadBase> messagesToPublish = new HashMap<>();
        messagesToPublish.put("coupledResponseId", createMockDeciderResponseMessage(contextLogger));
        messagesToPublish.put("factMessageId", createMockNotificationMessage(contextLogger));
        messagesToPublish.put("decoupledRequestId", createMockDeciderMessage(contextLogger)
                .withStack(List.of()).withMessageType("app:decoupled-request-messageType"));
        assertGetKafkaMessagesToPublish(messagesToPublish, 0, 3);
    }

    @Test
    public void testGetKafkaMessageCoupledRequest() {
        Map<String, MPFPayloadBase> messagesToPublish = new HashMap<>();
        messagesToPublish.put("coupledActivityRequestId", createMockActivityMessage(contextLogger));
        messagesToPublish.put("coupledDeciderRequestId", createMockDeciderMessage(contextLogger));
        assertGetKafkaMessagesToPublish(messagesToPublish, 2, 0);
    }

    @Test
    public void testGetKafkaMessageMultiRegionMessages() {
        Map<String, MPFPayloadBase> messagesToPublish = new HashMap<>();
        messagesToPublish.put("coupledMrRequest", createMockActivityOutboundMessage(createMockActivityMultiRegionMessage(contextLogger),
                new ForwardingOutboundMpfMessageV1().withData(new Data().withAppS3Message("messageFile")), contextLogger));
        // MR response is wrapped in outbound request and not worth distinguishing from MR request
        messagesToPublish.put("coupledMrResponse", createMockActivityOutboundMessage(createMockMultiRegionResponseMessage(createMockDeciderResponseMessage(contextLogger)),
                new ForwardingOutboundMpfMessageV1().withData(new Data().withAppS3Message("messageFile")), contextLogger));
        assertGetKafkaMessagesToPublish(messagesToPublish, 2, 0);
    }

    @Test
    public void testGetKafkaMessageCoupledTimerRequestMessages() {
        when(mpfConfigRetriever.useServiceIdInTimers()).thenReturn(true);
        Map<String, MPFPayloadBase> messagesToPublish = new HashMap<>();
        messagesToPublish.put("coupledTimerRequestId", createMockTimerRequestMessage(contextLogger, new TLTimerMessageV2()
                .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                .withMessageType(ACTIVITY_MESSAGE_TYPE)
                .withMsUntilExecute(60000)
                .withPayload(new MPFBaseUtil.MessagePayload())
                .withTimerName("CoupledTimerRequest")));
        assertGetKafkaMessagesToPublish(messagesToPublish, 1, 0);
    }

    @Test
    public void testGetKafkaMessageLegacyCoupledTimerRequestMessages() {
        when(mpfConfigRetriever.useServiceIdInTimers()).thenReturn(false);
        Map<String, MPFPayloadBase> messagesToPublish = new HashMap<>();
        messagesToPublish.put("coupledTimerRequestId", createMockTimerRequestMessage(contextLogger, new TLTimerMessageV2()
                .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                .withMessageType(ACTIVITY_MESSAGE_TYPE)
                .withMsUntilExecute(60000)
                .withPayload(new MPFBaseUtil.MessagePayload())
                .withTimerName("CoupledTimerRequest")));
        assertGetKafkaMessagesToPublish(messagesToPublish, 1, 0);
    }

    @Test
    public void testGetKafkaMessageNonCoupledTimerMessages() {
        Map<String, MPFPayloadBase> messagesToPublish = new HashMap<>();
        messagesToPublish.put("decoupledTimerRequestId", createMockTimerRequestMessage(contextLogger, new TLTimerMessageV2()
                .withMessageService(ACTIVITY_MESSAGE_SERVICE)
                .withMessageType(ACTIVITY_MESSAGE_TYPE)
                .withMsUntilExecute(60000)
                .withPayload(new MPFBaseUtil.MessagePayload())
                .withTimerName("DecoupledTimerRequest")
                .withSendNoResponse(true)));
        messagesToPublish.put("timerFactId", createMockTimerMessage(contextLogger, new MPFBaseUtil.MessagePayload()));
        messagesToPublish.put("retryTimerId", createMockTimerMessageError(contextLogger, "{}", mock(TranslateClient.class)));
        assertGetKafkaMessagesToPublish(messagesToPublish, 0, 3);
    }

    @Test
    public void testGetKafkaMessageMultipleMessageTypes() {
        Map<String, MPFPayloadBase> messagesToPublish = new HashMap<>();
        messagesToPublish.put("factMessageId", createMockNotificationMessage(contextLogger));
        messagesToPublish.put("decoupledRequestId", createMockDeciderMessage(contextLogger)
                .withStack(List.of()).withMessageType("app:decoupled-request-messageType"));
        messagesToPublish.put("coupledActivityRequestId", createMockActivityMessage(contextLogger));
        assertGetKafkaMessagesToPublish(messagesToPublish, 1, 2);
    }

    @Test
    public void testProcessOutgoingMessages_OpenTelemetryTracingExecuted() {
        Message outgoingMessage = createMockNotificationMessage(contextLogger);
        List<KafkaOutboundMessageWrapper> outgoingMessages = List.of(KafkaOutboundMessageWrapper.builder()
                .withS3MessageKey("id")
                .withTopicName("testTopic")
                .withKafkaMessageJson("kafkaMessageJson")
                .withMessageType("testMessageType")
                .withPauseDuration(0)
                .withCallingAppName("testApp")
                .withTotalMessageSize(100L)
                .build());

        doReturn(Single.just(List.of(outgoingMessage))).when(adapterV2)
                .processMessage(any(MPFPayloadBase.class), any(TLMessageProcessor.class));
        when(adapterV2.uploadMessagesToS3(anyList()))
                .thenReturn(Single.just(Map.of("id", outgoingMessage)));
        doReturn(Single.just(outgoingMessages))
                .when(adapterV2).createKafkaMessages(anyMap(), any(MPFKafkaConfig.class));

        when(kafkaProducer.publishKafkaMessage(any(KafkaOutboundMessageWrapper.class)))
                .thenReturn(Completable.complete());

        String ccId = "ccId"; String cbId = "cbId";
        spiedController.processConsumerRecord(getMockMessageHolderV2(), ccId, cbId)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verifyStatic(MessageUtils.class, times(1));
        MessageUtils.initiateSpan(
                any(TLOpenTelemetryClientVertxImpl.class), any(ContextLogger.class),
                any(TraceMessageOperationInformation.class), any());

        verifyStatic(MessageUtils.class, times(1));
        MessageUtils.endSpan(
                any(TLOpenTelemetryClientVertxImpl.class), any(ContextLogger.class),
                any(TLOperation.class), any(TraceMessageOperationInformation.class), eq(null));
    }

    /**
     * Verify the number of coupled request messages and non-coupled request messages to be published to Kafka
     *
     * @param messagesToPublish             Map of message id to messages to publish
     * @param numExpectedCoupledRequests    Number of coupled request messages expected to publish later
     * @param numExpectedNonCoupledRequests Number of messages that are not coupled request messages expected.
     */
    private void assertGetKafkaMessagesToPublish(Map<String, MPFPayloadBase> messagesToPublish,
                                                 int numExpectedCoupledRequests,
                                                 int numExpectedNonCoupledRequests) {
        batchController = new MPFBatchController(pipeline, consumerConfig);
        MessageHolder messageHolder = getMessageHolder(TOPIC, 0).withMessageAdapter(adapterV2);

        when(adapterV2.uploadMessagesToS3(anyList())).thenReturn(Single.just(messagesToPublish));
        when(adapterV2.createKafkaMessages(anyMap(), any(MPFKafkaConfig.class)))
                .thenAnswer(inv -> {
                    Map<String, MPFPayloadBase> messages = inv.getArgument(0);
                    return Single.just(MPFBaseUtil.getMockKafkaOutboundMessageWrappers(messages.size()));
                });

        ArgumentCaptor<KafkaOutboundMessageWrapper> outgoingMessagesCaptor = ArgumentCaptor.forClass(KafkaOutboundMessageWrapper.class);

        spiedController.processConsumerRecord(messageHolder, "ccId", "cbId")
                .test().awaitCount(1).assertNoErrors();
        assertTrue(messageHolder.getOutgoingMessages().isEmpty());

        verify(kafkaProducer, times(messagesToPublish.size())).publishKafkaMessage(outgoingMessagesCaptor.capture());

        batchController.processConsumerRecord(messageHolder, "ccId", "cbId")
                .test().awaitCount(1).assertNoErrors();

        assertEquals(numExpectedCoupledRequests, messageHolder.getOutgoingMessages().size());
    }

    private KafkaConsumerRecords<String, String> getMockKafkaConsumerRecords() {
        TopicPartition topicPartition = new TopicPartition(TOPIC, PARTITION);
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(TOPIC, PARTITION, 0L, KEY,
                Json.encode(createMockDeciderMessage(contextLogger)
                        .withTotalMessageSize(500L)));
        List<ConsumerRecord<String, String>> consumerRecordList = new ArrayList<>();
        consumerRecordList.add(consumerRecord);
        Map<TopicPartition, List<ConsumerRecord<String, String>>> consumerRecordsMap = new HashMap<>();
        consumerRecordsMap.put(topicPartition, consumerRecordList);
        ConsumerRecords<String, String> consumerRecords = new ConsumerRecords<>(consumerRecordsMap);
        io.vertx.kafka.client.consumer.KafkaConsumerRecords<String, String> records =
                new KafkaConsumerRecordsImpl<>(consumerRecords);
        return new KafkaConsumerRecords<>(records);
    }

    private MessageHolder getMockMessageHolderRecord() {
        return new MessageHolder(getMockKafkaConsumerRecords().recordAt(0));
    }

    public static KafkaConsumerRecord<String, String> getMockKafkaConsumerRecordV2(String messageString,
                                                                                     long offset) {
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(TOPIC, PARTITION, offset, KEY,
                messageString);
        return new KafkaConsumerRecord<>(new KafkaConsumerRecordImpl<>(consumerRecord));
    }

    public static KafkaConsumerRecord<String, String> getMockKafkaConsumerRecordWithSqsHeadersV2(
            String messageString, long offset) {
        return getMockKafkaConsumerRecordWithSqsHeadersV2(messageString, offset, 2, 5);
    }

    public static KafkaConsumerRecord<String, String> getMockKafkaConsumerRecordWithSqsHeadersV2(
            String messageString, long offset, int initialDelay, int receiveCount) {
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(TOPIC, PARTITION, offset, KEY,
                messageString);
        consumerRecord.headers().add(RECEIPT_HANDLE_HEADER, "receiptHandle".getBytes(StandardCharsets.UTF_8));
        consumerRecord.headers().add(INITIAL_DELAY_HEADER, String.valueOf(initialDelay).getBytes(StandardCharsets.UTF_8));
        consumerRecord.headers().add(RECEIVE_COUNT_HEADER, String.valueOf(receiveCount).getBytes(StandardCharsets.UTF_8));
        consumerRecord.headers().add(QUEUE_URL_HEADER, "queueUrl".getBytes(StandardCharsets.UTF_8));
        consumerRecord.headers().add(MESSAGE_ID_HEADER, DnpUtils.uuid().getBytes());
        return new KafkaConsumerRecord<>(new KafkaConsumerRecordImpl<>(consumerRecord));
    }

    private static MessageHolder getMockMessageHolderV2(Message message) {
        message.setPayload(null);
        message.setS3Details(null);
        message.setStack(null);
        message.getContext().getHeaders().setStack(trimStack(contextLogger,
                message.getContext().getHeaders().getStack()));
        message.getContext().getHeaders().getContext().setAuthzToken(null);
        String encodedMessage = Json.encode(message);
        return new MessageHolder(getMockKafkaConsumerRecordV2(encodedMessage, 0L));
    }

    public static MessageHolder getMockMessageHolderV2() {
        return getMockMessageHolderV2(createMockV2Message(contextLogger));
    }

    private MessageHolder getMockMessageHolderErrorMessageV2() {
        return getMockMessageHolderV2(createMockErrorMessage(contextLogger));
    }

    private KafkaConsumerRecord<String, String> getMockKafkaConsumerRecordAdditionalFieldsV2() {
        return getMockKafkaConsumerRecordV2(createMockV2MessageJsonStringWithAdditionalFields(createMockErrorMessage(contextLogger)), 0);
    }

    private MessageHolder getMockMessageHolderTransactionWorkflow() {
        return getMockMessageHolderV2(createMockTransactionWorkflowMessage(contextLogger));
    }

    private void verifyTimerMessageUpload() {
        List<MPFPayloadBase> uploadedMessages = s3UploadCaptor.getValue();
        assertEquals(1, uploadedMessages.size());
        assertEquals(MESSAGE_SERVICE_MANAGER_SUBMIT_MESSAGE_TIMER_TYPE_V6, ((Message) uploadedMessages.get(0)).getMessageType());
    }

    private void veridyStackEntry() {
        List<MPFPayloadBase> uploads = s3UploadCaptor.getValue();
        assertEquals(1, uploads.size());
        Map<String, Object> stack = ((Message) uploads.get(0)).getContext().getHeaders().getStack();
        assertEquals(3, stack.size());
        assertEquals("local|app-name|ammodule|app-name:decider:v1|app-name:decider-service:v1", stack.get("2"));
    }
}
