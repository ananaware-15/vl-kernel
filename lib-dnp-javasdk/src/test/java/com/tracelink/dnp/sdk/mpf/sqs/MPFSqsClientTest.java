/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.sqs;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.MpfSqsConfigurationTypeDefinition;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ParallelConsumer;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.mpf.controller.MPFControllerTest;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.micrometer.core.instrument.Counter;
import io.reactivex.Observable;
import io.reactivex.exceptions.CompositeException;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordsImpl;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecords;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;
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
import org.mockito.ArgumentMatcher;
import org.mockito.Mockito;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.exception.SdkInterruptedException;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import software.amazon.awssdk.services.sqs.SqsAsyncClientBuilder;
import software.amazon.awssdk.services.sqs.model.BatchResultErrorEntry;
import software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityBatchRequest;
import software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityBatchResponse;
import software.amazon.awssdk.services.sqs.model.CreateQueueRequest;
import software.amazon.awssdk.services.sqs.model.CreateQueueResponse;
import software.amazon.awssdk.services.sqs.model.DeleteMessageBatchRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageBatchResponse;
import software.amazon.awssdk.services.sqs.model.GetQueueAttributesRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueAttributesResponse;
import software.amazon.awssdk.services.sqs.model.ListQueuesRequest;
import software.amazon.awssdk.services.sqs.model.ListQueuesResponse;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequestEntry;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchResponse;
import software.amazon.awssdk.services.sqs.model.SetQueueAttributesRequest;
import software.amazon.awssdk.services.sqs.model.SetQueueAttributesResponse;
import software.amazon.awssdk.services.sqs.model.SqsException;

import java.net.UnknownHostException;
import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.INITIAL_DELAY_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.MESSAGE_ID_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.QUEUE_URL_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.RECEIPT_HANDLE_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.RECEIVE_COUNT_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.S3_EXCEPTION_ENCOUNTERED_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.SQS_THROTTLING_ERROR_ENCOUNTERED_HEADER;
import static com.tracelink.dnp.sdk.mpf.controller.MPFControllerTest.getMockKafkaConsumerRecordWithSqsHeadersV2;
import static com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.SizeBasedWorkQueueManager.MPF_TOTAL_MESSAGE_SIZE_HEADER;
import static com.tracelink.dnp.sdk.mpf.sqs.MPFSqsClient.REQUEST_TOO_LARGE_STATUS_CODE;
import static com.tracelink.dnp.sdk.mpf.sqs.MPFSqsClient.isSqsSendErrorRetryable;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.TOPIC;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getConsumerRecord;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockKafkaConsumerRecords;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockKafkaConsumerRecordsWithReceiveCount;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.LICENSE_PLATE_DELIMITER;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.MAX_NUM_OF_LP_SEGMENTS_DEFAULT;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.SQS_MESSAGE_ERROR_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.SQS_MESSAGE_RETRY_COUNT_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.SQS_MESSAGE_SUCCESS_COUNTER;
import static java.lang.Boolean.TRUE;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.argThat;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.whenNew;

/**
 * Test class for MPFSqsClient.
 * <p>
 * Create 17JAN2024
 *
 * @author Jackson Powell
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({SqsAsyncClient.class, PropertiesUtils.class, MPFSqsClient.class})
public class MPFSqsClientTest extends MPFTestBaseHelper {
    private static final String SQS_QUEUE_SUFFIX = "-mpf";
    private static final String DLQ_NAME_POST_APP_ID = SQS_QUEUE_SUFFIX + MPFSqsClient.SQS_DLQ_NAME_SUFFIX;
    private static SqsAsyncClient sqsClient;
    private TLMessagePipelineManager pipelineManager;
    private MPFSqsClient mpfSqsClient;
    private ContextLogger logger;
    private String mockAppId;
    private String mockAppName;
    private String mockDlqUrl;
    private String mockDlqArn;
    private String mockQueueUrl;
    private MetricRegistry metricRegistry;
    private Counter oneRetrySqsSuccessCounter;
    private Counter twoRetrySqsSuccessCounter;
    private Counter threeRetrySqsSuccessCounter;
    private Counter sqsErrorCounter;


    private static final int DEFAULT_PROCESSING_TIMEOUT_MIN = 2;
    private static final String DEFAULT_VISIBILITY_TIMEOUT_SECS =
            String.valueOf(TimeUnit.MINUTES.toSeconds(DEFAULT_PROCESSING_TIMEOUT_MIN));
    private static final int DEFAULT_CONSUMER_POLL_INTERVAL_MS = 5000;
    private static final String DEFAULT_RECEIVE_MESSAGE_WAIT_TIME_SECS =
            String.valueOf(TimeUnit.MILLISECONDS.toSeconds(DEFAULT_CONSUMER_POLL_INTERVAL_MS));
    private static final int DEFAULT_INITIAL_DELAY = 10;
    private static final int DEFAULT_INVALID_INT = -1;
    private static final String DEFAULT_INVALID_STRING = "-1";

    @Rule
    public TestName testName = new TestName();

    @BeforeClass
    public static void before() throws Exception {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + MPFSqsClientTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");

        sqsClient = mock(SqsAsyncClient.class);
        SqsAsyncClientBuilder sqsClientBuilder = mock(SqsAsyncClientBuilder.class);
        when(sqsClientBuilder.build()).thenReturn(sqsClient);
        when(sqsClientBuilder.credentialsProvider(any(AwsCredentialsProvider.class))).thenReturn(sqsClientBuilder);
        when(sqsClientBuilder.overrideConfiguration(any(ClientOverrideConfiguration.class))).thenReturn(sqsClientBuilder);
        when(sqsClientBuilder.region(any(Region.class))).thenReturn(sqsClientBuilder);
        mockStatic(SqsAsyncClient.class);
        when(SqsAsyncClient.builder()).thenReturn(sqsClientBuilder);
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + MPFSqsClientTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        init();

        mockStatic(PropertiesUtils.class);
        when(PropertiesUtils.isLocal()).thenReturn(false);

        ModuleContext moduleContext = spy(MPFTestBaseHelper.moduleContext);
        // Set app id as a new UUID for each test to allow distinguishing calls to static sqsClient per test method
        mockAppId = DnpUtils.uuid();
        mockAppName = testName.getMethodName();
        when(moduleContext.getApplicationId()).thenReturn(mockAppId);
        when(moduleContext.getApplicationName()).thenReturn(mockAppName);
        logger = UnitTestUtils.createUnitTestLogger(MPFSqsClientTest.class);

        pipelineManager = mock(TLMessagePipelineManager.class);
        when(pipelineManager.getModuleContext()).thenReturn(moduleContext);
        when(pipelineManager.getContextLogger()).thenReturn(logger);

        sqsErrorCounter = PowerMockito.mock(Counter.class);
        oneRetrySqsSuccessCounter = mock(Counter.class);
        twoRetrySqsSuccessCounter = mock(Counter.class);
        threeRetrySqsSuccessCounter = mock(Counter.class);
        metricRegistry = PowerMockito.mock(MetricRegistry.class);

        when(metricRegistry.counter(eq(SQS_MESSAGE_ERROR_COUNTER), anyMap())).thenReturn(sqsErrorCounter);
        when(metricRegistry.counter(eq(SQS_MESSAGE_SUCCESS_COUNTER), eq(List.of(Pair.of(SQS_MESSAGE_RETRY_COUNT_TAG, "1"))))).thenReturn(oneRetrySqsSuccessCounter);
        when(metricRegistry.counter(eq(SQS_MESSAGE_SUCCESS_COUNTER), eq(List.of(Pair.of(SQS_MESSAGE_RETRY_COUNT_TAG, "2"))))).thenReturn(twoRetrySqsSuccessCounter);
        when(metricRegistry.counter(eq(SQS_MESSAGE_SUCCESS_COUNTER), eq(List.of(Pair.of(SQS_MESSAGE_RETRY_COUNT_TAG, "3"))))).thenReturn(threeRetrySqsSuccessCounter);
        whenNew(MetricRegistry.class).withAnyArguments().thenReturn(metricRegistry);
        mpfSqsClient = new MPFSqsClient(pipelineManager);

        mockDlqUrl = String.format("https://sqs.us-east-1.amazonaws.com/858085561676/local-local-%s-mpf-dlq",
                mockAppId);
        mockDlqArn = String.format("arn:aws:sqs:us-east-1:858085561676:local-local-%s-mpf-dlq",
                mockAppId);

        doReturn(CompletableFuture.completedFuture(CreateQueueResponse.builder().queueUrl(mockDlqUrl).build()))
                .when(sqsClient).createQueue(argThat((ArgumentMatcher<CreateQueueRequest>) argument ->
                        argument.queueName().endsWith(MPFSqsClient.SQS_DLQ_NAME_SUFFIX)));

        doReturn(CompletableFuture.completedFuture(GetQueueAttributesResponse.builder()
                .attributes(Map.of(QueueAttributeName.QUEUE_ARN, mockDlqArn)).build()))
                .when(sqsClient).getQueueAttributes(argThat((ArgumentMatcher<GetQueueAttributesRequest>) argument ->
                        argument.queueUrl().equals(mockDlqUrl)));

        mockQueueUrl = String.format("https://sqs.us-east-1.amazonaws.com/858085561676/local-local-%s-mpf",
                mockAppId);
        doReturn(CompletableFuture.completedFuture(CreateQueueResponse.builder().queueUrl(mockQueueUrl).build()))
                .when(sqsClient).createQueue(argThat((ArgumentMatcher<CreateQueueRequest>) argument ->
                        argument.queueName().endsWith(SQS_QUEUE_SUFFIX)));
        doReturn(CompletableFuture.completedFuture(mockGetQueueAttributeResponse(DEFAULT_VISIBILITY_TIMEOUT_SECS,
                DEFAULT_RECEIVE_MESSAGE_WAIT_TIME_SECS, MPFSqsClient.MPF_SQS_RETRIES_DEFAULT)))
                .when(sqsClient).getQueueAttributes(argThat((ArgumentMatcher<GetQueueAttributesRequest>) argument ->
                        argument.queueUrl().equals(mockQueueUrl)));
        doReturn(CompletableFuture.completedFuture(SetQueueAttributesResponse.builder().build()))
                .when(sqsClient).setQueueAttributes(any(SetQueueAttributesRequest.class));

        doReturn(CompletableFuture.completedFuture(ListQueuesResponse.builder()
                .queueUrls(List.of(mockQueueUrl, mockDlqUrl)).build()))
                .when(sqsClient).listQueues(any(ListQueuesRequest.class));

    }

    @Test
    public void testSendMessageToSqsQueue() {
        when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(SendMessageBatchResponse.builder().build()));
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getDefaultMessagePipelineConfig();
        int initialDelay = 37;
        mockMessagePipelineConfig(messagePipelineConfig
                .withMpfSqsConfiguration(new MpfSqsConfigurationTypeDefinition()
                        .withMpfSqsInitialDelayInSeconds(initialDelay)));
        mpfSqsClient.defineSqsQueues(List.of(messagePipelineConfig))
                .test()
                .awaitCount(1)
                .assertNoErrors();
        long offset = 5;
        String encodedMessage = Json.encode(createMockDeciderMessage(logger)).get();
        ArgumentCaptor<SendMessageBatchRequest> sendMessageCaptor = ArgumentCaptor.forClass(SendMessageBatchRequest.class);
        mpfSqsClient.sendMessageBatchToSqs(List.of(MPFControllerTest.getMockKafkaConsumerRecordV2(encodedMessage, offset)), false)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertResult();
        verify(sqsClient, atLeastOnce()).sendMessageBatch(sendMessageCaptor.capture());
        List<SendMessageBatchRequest> filteredCaptor = sendMessageCaptor.getAllValues().stream()
                .filter(sendMessageRequest -> sendMessageRequest.queueUrl().equals(mockQueueUrl))
                .collect(Collectors.toList());
        SendMessageBatchRequestEntry actualSendMessage = filteredCaptor.get(0).entries().get(0);
        assertEquals(1, filteredCaptor.size());
        assertEquals(1, filteredCaptor.get(0).entries().size());
        assertEquals(initialDelay, actualSendMessage.delaySeconds().intValue());
        MPFSqsMessage sqsMessage = Json.decodeValue(actualSendMessage.messageBody(), MPFSqsMessage.class).get();
        assertEquals(TOPIC, sqsMessage.getTopic());
        assertEquals(offset, sqsMessage.getOffset());
        assertEquals(encodedMessage, sqsMessage.getValue());
    }

    @Test
    public void testSendMessageToSqsQueuePcEnabled() {
        when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(SendMessageBatchResponse.builder().build()));
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getDefaultMessagePipelineConfigPcEnabled();
        int initialDelay = 37;
        messagePipelineConfig.getParallelConsumer().getMpfSqsConfiguration().setMpfSqsInitialDelayInSeconds(initialDelay);
        mockMessagePipelineConfig(messagePipelineConfig);
        mpfSqsClient.defineSqsQueues(List.of(messagePipelineConfig))
                .test()
                .awaitCount(1)
                .assertNoErrors();
        long offset = 5;
        String encodedMessage = Json.encode(createMockDeciderMessage(logger)).get();
        ArgumentCaptor<SendMessageBatchRequest> sendMessageCaptor = ArgumentCaptor.forClass(SendMessageBatchRequest.class);
        mpfSqsClient.sendMessageBatchToSqs(List.of(MPFControllerTest.getMockKafkaConsumerRecordV2(encodedMessage, offset)), false)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertResult();
        verify(sqsClient, atLeastOnce()).sendMessageBatch(sendMessageCaptor.capture());
        List<SendMessageBatchRequest> filteredCaptor = sendMessageCaptor.getAllValues().stream()
                .filter(sendMessageRequest -> sendMessageRequest.queueUrl().equals(mockQueueUrl))
                .collect(Collectors.toList());
        SendMessageBatchRequestEntry actualSendMessage = filteredCaptor.get(0).entries().get(0);
        assertEquals(1, filteredCaptor.size());
        assertEquals(1, filteredCaptor.get(0).entries().size());
        assertEquals(initialDelay, actualSendMessage.delaySeconds().intValue());
        MPFSqsMessage sqsMessage = Json.decodeValue(actualSendMessage.messageBody(), MPFSqsMessage.class).get();
        assertEquals(TOPIC, sqsMessage.getTopic());
        assertEquals(offset, sqsMessage.getOffset());
        assertEquals(encodedMessage, sqsMessage.getValue());
    }

    @Test
    public void testSendMessageToSqsQueueLongLicensePlate() {
        when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(SendMessageBatchResponse.builder().build()));
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getDefaultMessagePipelineConfig();
        int initialDelay = 37;
        mockMessagePipelineConfig(messagePipelineConfig
                .withMpfSqsConfiguration(new MpfSqsConfigurationTypeDefinition()
                        .withMpfSqsInitialDelayInSeconds(initialDelay)));
        mpfSqsClient.defineSqsQueues(List.of(messagePipelineConfig))
                .test()
                .awaitCount(1)
                .assertNoErrors();
        long offset = 5;
        com.tracelink.dnp.adminutils.mpf.message.Message message = createMockDeciderMessage(logger);
        HeadersInternalRequestHeaderV2 header = message.getContext().getHeaders();
        for (int i = 0; i < 110; i++) {
            header.setLicensePlate(new LogLicensePlate(header.getLicensePlate()).generateChildLicensePlate());
        }

        String encodedMessage = Json.encode(message).get();
        ArgumentCaptor<SendMessageBatchRequest> sendMessageCaptor = ArgumentCaptor.forClass(SendMessageBatchRequest.class);
        mpfSqsClient.sendMessageBatchToSqs(List.of(MPFControllerTest.getMockKafkaConsumerRecordV2(encodedMessage, offset)), false)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertResult();
        verify(sqsClient, atLeastOnce()).sendMessageBatch(sendMessageCaptor.capture());
        List<SendMessageBatchRequest> filteredCaptor = sendMessageCaptor.getAllValues().stream()
                .filter(sendMessageRequest -> sendMessageRequest.queueUrl().equals(mockQueueUrl))
                .collect(Collectors.toList());
        SendMessageBatchRequestEntry actualSendMessage = filteredCaptor.get(0).entries().get(0);
        assertEquals(1, filteredCaptor.size());
        assertEquals(1, filteredCaptor.get(0).entries().size());
        assertEquals(initialDelay, actualSendMessage.delaySeconds().intValue());
        MPFSqsMessage sqsMessage = Json.decodeValue(actualSendMessage.messageBody(), MPFSqsMessage.class).get();
        assertEquals(TOPIC, sqsMessage.getTopic());
        assertEquals(offset, sqsMessage.getOffset());
        com.tracelink.dnp.adminutils.mpf.message.Message sentMpfMessage = Json.decodeValue(sqsMessage.getValue(),
                com.tracelink.dnp.adminutils.mpf.message.Message.class).get();
        String[] segments = sentMpfMessage.getContext().getHeaders().getLicensePlate().split(LICENSE_PLATE_DELIMITER);
        assertEquals(MAX_NUM_OF_LP_SEGMENTS_DEFAULT, segments.length);
    }

    @Test
    public void testSendMessageToSqsDlq() {
        when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(SendMessageBatchResponse.builder().build()));
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getDefaultMessagePipelineConfig();
        int initialDelay = 37;
        mockMessagePipelineConfig(messagePipelineConfig
                .withMpfSqsConfiguration(new MpfSqsConfigurationTypeDefinition()
                        .withMpfSqsInitialDelayInSeconds(initialDelay)));
        mpfSqsClient.defineSqsQueues(List.of(messagePipelineConfig))
                .test()
                .awaitCount(1)
                .assertNoErrors();
        long offset = 5;
        String encodedMessage = Json.encode(createMockDeciderMessage(logger)).get();
        ArgumentCaptor<SendMessageBatchRequest> sendMessageCaptor = ArgumentCaptor.forClass(SendMessageBatchRequest.class);
        mpfSqsClient.sendMessageBatchToSqs(List.of(MPFControllerTest.getMockKafkaConsumerRecordV2(encodedMessage, offset)), true)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertResult();
        verify(sqsClient, atLeastOnce()).sendMessageBatch(sendMessageCaptor.capture());
        List<SendMessageBatchRequest> filteredCaptor = sendMessageCaptor.getAllValues().stream()
                .filter(sendMessageRequest -> sendMessageRequest.queueUrl().equals(mockDlqUrl))
                .collect(Collectors.toList());
        SendMessageBatchRequestEntry actualSendMessage = filteredCaptor.get(0).entries().get(0);
        assertEquals(1, filteredCaptor.size());
        assertEquals(1, filteredCaptor.get(0).entries().size());
        assertEquals(initialDelay, actualSendMessage.delaySeconds().intValue());
        MPFSqsMessage sqsMessage = Json.decodeValue(actualSendMessage.messageBody(), MPFSqsMessage.class).get();
        assertEquals(TOPIC, sqsMessage.getTopic());
        assertEquals(offset, sqsMessage.getOffset());
        assertEquals(encodedMessage, sqsMessage.getValue());
    }

    @Test
    public void testSendMessageToSqsQueuePartialError() {
        when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(SendMessageBatchResponse.builder()
                        .failed(BatchResultErrorEntry.builder().build()).build()));
        mpfSqsClient.defineSqsQueues(List.of(getDefaultMessagePipelineConfig()))
                .test()
                .awaitCount(1)
                .assertNoErrors();
        String encodedMessage = Json.encode(createMockDeciderMessage(logger)).get();
        ArgumentCaptor<SendMessageBatchRequest> sendMessageCaptor = ArgumentCaptor.forClass(SendMessageBatchRequest.class);
        mpfSqsClient.sendMessageBatchToSqs(List.of(MPFControllerTest.getMockKafkaConsumerRecordV2(encodedMessage, 0L)), false)
                .test()
                .awaitCount(1)
                .assertError(SqsException.class);
        verify(sqsClient, atLeastOnce()).sendMessageBatch(sendMessageCaptor.capture());
        List<SendMessageBatchRequest> filteredCaptor = sendMessageCaptor.getAllValues().stream()
                .filter(sendMessageRequest -> sendMessageRequest.queueUrl().equals(mockQueueUrl))
                .collect(Collectors.toList());
        assertEquals(1, filteredCaptor.size());
        assertEquals(1, filteredCaptor.get(0).entries().size());
    }

    @Test
    public void testSendMessageToSqsQueueError() {
        when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
                .thenReturn(CompletableFuture.failedFuture(SqsException.builder().build()));
        mpfSqsClient.defineSqsQueues(List.of(getDefaultMessagePipelineConfig()))
                .test()
                .awaitCount(1)
                .assertNoErrors();
        String encodedMessage = Json.encode(createMockDeciderMessage(logger)).get();
        ArgumentCaptor<SendMessageBatchRequest> sendMessageCaptor = ArgumentCaptor.forClass(SendMessageBatchRequest.class);
        mpfSqsClient.sendMessageBatchToSqs(List.of(MPFControllerTest.getMockKafkaConsumerRecordV2(encodedMessage, 0L)), false)
                .test()
                .awaitCount(1)
                .assertError(SqsException.class);
        verify(sqsClient, atLeastOnce()).sendMessageBatch(sendMessageCaptor.capture());
        List<SendMessageBatchRequest> filteredCaptor = sendMessageCaptor.getAllValues().stream()
                .filter(sendMessageRequest -> sendMessageRequest.queueUrl().equals(mockQueueUrl))
                .collect(Collectors.toList());
        assertEquals(1, filteredCaptor.size());
        assertEquals(1, filteredCaptor.get(0).entries().size());
    }

    @Test
    public void testSendManyMessagesToSqsQueue() {
        when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(SendMessageBatchResponse.builder().build()));
        mpfSqsClient.defineSqsQueues(List.of(getDefaultMessagePipelineConfig()))
                .test()
                .awaitCount(1)
                .assertNoErrors();
        ArgumentCaptor<SendMessageBatchRequest> sendMessageCaptor = ArgumentCaptor.forClass(SendMessageBatchRequest.class);
        int numMessages = 34;
        AtomicInteger offset = new AtomicInteger(0);
        Json.encode(createMockDeciderMessage(logger))
                .toSingle()
                .map(encodedMessage -> MPFControllerTest.getMockKafkaConsumerRecordV2(encodedMessage, offset.addAndGet(1)))
                .toObservable()
                .repeat(numMessages)
                .toList()
                .flatMapCompletable(messages -> mpfSqsClient.sendMessageBatchToSqs(messages, false))
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertResult();

        verify(sqsClient, atLeastOnce()).sendMessageBatch(sendMessageCaptor.capture());
        List<SendMessageBatchRequest> filteredCaptor = sendMessageCaptor.getAllValues().stream()
                .filter(sendMessageRequest -> sendMessageRequest.queueUrl().equals(mockQueueUrl))
                .collect(Collectors.toList());
        SendMessageBatchRequestEntry actualSendMessage = filteredCaptor.get(3).entries().get(3);
        assertEquals(4, filteredCaptor.size());
        assertEquals(10, filteredCaptor.get(0).entries().size());
        assertEquals(10, filteredCaptor.get(1).entries().size());
        assertEquals(10, filteredCaptor.get(2).entries().size());
        assertEquals(4, filteredCaptor.get(3).entries().size());
        MPFSqsMessage sqsMessage = Json.decodeValue(actualSendMessage.messageBody(), MPFSqsMessage.class).get();
        assertEquals(offset.get(), sqsMessage.getOffset());
    }

    @Test
    public void testSendManyMessagesToSqsQueuePartialError() {
        when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(SendMessageBatchResponse.builder()
                        .failed(List.of(BatchResultErrorEntry.builder().build(), BatchResultErrorEntry.builder().build())).build()));
        mpfSqsClient.defineSqsQueues(List.of(getDefaultMessagePipelineConfig()))
                .test()
                .awaitCount(1)
                .assertNoErrors();
        ArgumentCaptor<SendMessageBatchRequest> sendMessageCaptor = ArgumentCaptor.forClass(SendMessageBatchRequest.class);
        int numMessages = 34;
        AtomicInteger offset = new AtomicInteger(0);
        Json.encode(createMockDeciderMessage(logger))
                .toSingle()
                .map(encodedMessage -> MPFControllerTest.getMockKafkaConsumerRecordV2(encodedMessage, offset.addAndGet(1)))
                .toObservable()
                .repeat(numMessages)
                .toList()
                .flatMapCompletable(messages -> mpfSqsClient.sendMessageBatchToSqs(messages, false))
                .test()
                .awaitCount(1)
                .assertError(CompositeException.class)
                .assertError(err -> ((CompositeException) err).getExceptions().size() == 8); // 2 failures per page, 4 pages

        verify(sqsClient, atLeastOnce()).sendMessageBatch(sendMessageCaptor.capture());
        List<SendMessageBatchRequest> filteredCaptor = sendMessageCaptor.getAllValues().stream()
                .filter(sendMessageRequest -> sendMessageRequest.queueUrl().equals(mockQueueUrl))
                .collect(Collectors.toList());
        SendMessageBatchRequestEntry actualSendMessage = filteredCaptor.get(3).entries().get(3);
        assertEquals(4, filteredCaptor.size());
        assertEquals(10, filteredCaptor.get(0).entries().size());
        assertEquals(10, filteredCaptor.get(1).entries().size());
        assertEquals(10, filteredCaptor.get(2).entries().size());
        assertEquals(4, filteredCaptor.get(3).entries().size());
        MPFSqsMessage sqsMessage = Json.decodeValue(actualSendMessage.messageBody(), MPFSqsMessage.class).get();
        assertEquals(offset.get(), sqsMessage.getOffset());
    }

    @Test
    public void testSendMessageToSqsQueueMaxDelay() {
        when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(SendMessageBatchResponse.builder().build()));
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getDefaultMessagePipelineConfig();
        int initialDelay = 3700;
        mockMessagePipelineConfig(messagePipelineConfig
                .withMpfSqsConfiguration(new MpfSqsConfigurationTypeDefinition()
                        .withMpfSqsInitialDelayInSeconds(initialDelay)));
        mpfSqsClient.defineSqsQueues(List.of(messagePipelineConfig))
                .test()
                .awaitCount(1)
                .assertNoErrors();
        long offset = 5;
        String encodedMessage = Json.encode(createMockDeciderMessage(logger)).get();
        ArgumentCaptor<SendMessageBatchRequest> sendMessageCaptor = ArgumentCaptor.forClass(SendMessageBatchRequest.class);
        mpfSqsClient.sendMessageBatchToSqs(List.of(MPFControllerTest.getMockKafkaConsumerRecordV2(encodedMessage, offset)), false)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertResult();
        verify(sqsClient, atLeastOnce()).sendMessageBatch(sendMessageCaptor.capture());
        List<SendMessageBatchRequest> filteredCaptor = sendMessageCaptor.getAllValues().stream()
                .filter(sendMessageRequest -> sendMessageRequest.queueUrl().equals(mockQueueUrl))
                .collect(Collectors.toList());
        SendMessageBatchRequestEntry actualSendMessage = filteredCaptor.get(0).entries().get(0);
        assertEquals(1, filteredCaptor.size());
        assertEquals(MPFSqsClient.DELAY_SECONDS_MAX, actualSendMessage.delaySeconds().intValue());
        MPFSqsMessage sqsMessage = Json.decodeValue(actualSendMessage.messageBody(), MPFSqsMessage.class).get();
        assertEquals(TOPIC, sqsMessage.getTopic());
        assertEquals(offset, sqsMessage.getOffset());
        assertEquals(encodedMessage, sqsMessage.getValue());
    }

    @Test
    public void testSendMessageBatchToSqsQueueNoSqsConfig() {
        when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(SendMessageBatchResponse.builder().build()));
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getDefaultMessagePipelineConfig()
                .withMpfSqsConfiguration(null);
        mockMessagePipelineConfig(messagePipelineConfig);
        mpfSqsClient.defineSqsQueues(List.of(messagePipelineConfig))
                .test()
                .awaitCount(1)
                .assertNoErrors();
        long offset = 5;
        String encodedMessage = Json.encode(createMockDeciderMessage(logger)).get();
        ArgumentCaptor<SendMessageBatchRequest> sendMessageCaptor = ArgumentCaptor.forClass(SendMessageBatchRequest.class);
        mpfSqsClient.sendMessageBatchToSqs(List.of(MPFControllerTest.getMockKafkaConsumerRecordV2(encodedMessage, offset),
                        MPFControllerTest.getMockKafkaConsumerRecordV2(encodedMessage, offset+1)), false)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertResult();
        verify(sqsClient, atLeastOnce()).sendMessageBatch(sendMessageCaptor.capture());

        List<SendMessageBatchRequest> filteredCaptor = sendMessageCaptor.getAllValues().stream()
                .filter(sendMessageRequest -> sendMessageRequest.queueUrl().equals(mockQueueUrl))
                .collect(Collectors.toList());
        SendMessageBatchRequestEntry actualSendMessage = filteredCaptor.get(0).entries().get(0);
        assertEquals(1, filteredCaptor.size());
        assertEquals(2, filteredCaptor.get(0).entries().size());
        assertEquals(DEFAULT_INITIAL_DELAY, actualSendMessage.delaySeconds().intValue());
        assertEquals(DEFAULT_INITIAL_DELAY, actualSendMessage.delaySeconds().intValue());
        MPFSqsMessage sqsMessage = Json.decodeValue(actualSendMessage.messageBody(), MPFSqsMessage.class).get();
        assertEquals(TOPIC, sqsMessage.getTopic());
        assertEquals(offset, sqsMessage.getOffset());
        assertEquals(encodedMessage, sqsMessage.getValue());
        MPFSqsMessage sqsMessage2 = Json.decodeValue(filteredCaptor.get(0).entries().get(1).messageBody(), MPFSqsMessage.class).get();
        assertEquals(TOPIC, sqsMessage2.getTopic());
        assertEquals(offset+1, sqsMessage2.getOffset());
        assertEquals(encodedMessage, sqsMessage2.getValue());
    }

    @Test
    public void testNoSendMessageToSqsQueueLocal() {
        mpfSqsClient.sendMessageBatchToSqs(List.of(), false)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertResult();

        when(PropertiesUtils.isLocal()).thenReturn(true);
        String encodedMessage = Json.encode(createMockDeciderMessage(logger)).get();
        mpfSqsClient.sendMessageBatchToSqs(List.of(MPFControllerTest.getMockKafkaConsumerRecordV2(encodedMessage, 0)), false)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertResult();
        verify(sqsClient, never())
                .sendMessageBatch(argThat((ArgumentMatcher<SendMessageBatchRequest>) arg -> arg.queueUrl().equals(mockQueueUrl)));
    }

    @Test
    public void testIsSqsSendErrorRetryable() {
        when(mpfConfigRetriever.blockConsumptionOnSqsError()).thenReturn(true);
        assertTrue(isSqsSendErrorRetryable(new CompletionException(SqsException.builder().build())));
        assertTrue(isSqsSendErrorRetryable(new CompletionException(SqsException.builder().statusCode(404).build())));
        assertTrue(isSqsSendErrorRetryable(new CompletionException(SdkClientException.builder()
                .cause(new UnknownHostException()).build())));
        assertTrue(isSqsSendErrorRetryable(new CompletionException(new SdkInterruptedException())));
        assertFalse(isSqsSendErrorRetryable(new CompletionException(SqsException.builder()
                .statusCode(REQUEST_TOO_LARGE_STATUS_CODE).build())));

        when(mpfConfigRetriever.blockConsumptionOnSqsError()).thenReturn(false);
        assertFalse(isSqsSendErrorRetryable(new CompletionException(SqsException.builder().build())));
        assertFalse(isSqsSendErrorRetryable(new CompletionException(SqsException.builder().statusCode(404).build())));
        assertFalse(isSqsSendErrorRetryable(new CompletionException(SdkClientException.builder()
                .cause(new UnknownHostException()).build())));
        assertFalse(isSqsSendErrorRetryable(new CompletionException(new SdkInterruptedException())));
        assertFalse(isSqsSendErrorRetryable(new CompletionException(SqsException.builder()
                .statusCode(REQUEST_TOO_LARGE_STATUS_CODE).build())));
    }

    @Test
    public void testSendMessagesExceedingBatchSizeLimit_sendIndividually() {
        when(sqsClient.sendMessageBatch(any(SendMessageBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(SendMessageBatchResponse.builder().build()));
        mpfSqsClient.defineSqsQueues(List.of(getDefaultMessagePipelineConfig()))
                .test()
                .awaitCount(1)
                .assertNoErrors();

        int numMessages = 5;
        com.tracelink.dnp.adminutils.mpf.message.Message mockMessage = createMockDeciderMessage(logger);
        // generate large message size
        mockMessage.setPayload("a".repeat(900_000));

        Json.encode(mockMessage)
                .toSingle()
                .map(encodedMessage -> MPFControllerTest.getMockKafkaConsumerRecordV2(encodedMessage, 1))
                .toObservable()
                .repeat(numMessages)
                .toList()
                .flatMapCompletable(messages -> mpfSqsClient.sendMessageBatchToSqs(messages, false))
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertResult();

        verify(sqsClient, times(numMessages)).sendMessageBatch(argThat(
                (ArgumentMatcher<SendMessageBatchRequest>) argument -> argument.queueUrl().equals(mockQueueUrl)));
    }

    @Test
    public void testReceiveMessagesFromSqsQueue() {
        long offset = 11;
        String encodedMessage = Json.encode(createMockDeciderMessage(logger)).get();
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

        MPFSqsMessage mpfSqsMessage = new MPFSqsMessage(mockKafkaConsumerRecord);
        Message sqsMessage = Message.builder().body(Json.encode(mpfSqsMessage).get()).build();
        ReceiveMessageResponse.Builder responseBuilder = ReceiveMessageResponse.builder().messages(sqsMessage);

        when(sqsClient.receiveMessage(any(ReceiveMessageRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(responseBuilder.build()));

        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getDefaultMessagePipelineConfig();
        mockMessagePipelineConfig(messagePipelineConfig.withConsumerMaxPollRecords(5));
        mpfSqsClient.defineSqsQueues(List.of(messagePipelineConfig))
                .test()
                .awaitCount(1)
                .assertNoErrors();
        ArgumentCaptor<ReceiveMessageRequest> receiveMessageCaptor = ArgumentCaptor.forClass(ReceiveMessageRequest.class);
        mpfSqsClient.receiveMessagesInMpfSqsQueue(5)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertResult(responseBuilder.build());
        verify(sqsClient, atLeastOnce()).receiveMessage(receiveMessageCaptor.capture());
        List<ReceiveMessageRequest> filteredCaptor = receiveMessageCaptor.getAllValues().stream()
                .filter(receiveMessageRequest -> receiveMessageRequest.queueUrl().equals(mockQueueUrl))
                .collect(Collectors.toList());
        ReceiveMessageRequest actualReceiveMessage = filteredCaptor.get(0);
        assertEquals(1, filteredCaptor.size());
        assertEquals(5, actualReceiveMessage.maxNumberOfMessages().intValue());
        assertEquals(mockQueueUrl, actualReceiveMessage.queueUrl());
        assertEquals(List.of(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT.toString()), actualReceiveMessage.attributeNamesAsStrings());
    }

    @Test
    public void testReceiveMessagesFromSqsQueueNoQueue() {
        long offset = 11;
        String encodedMessage = Json.encode(createMockDeciderMessage(logger)).get();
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

        MPFSqsMessage mpfSqsMessage = new MPFSqsMessage(mockKafkaConsumerRecord);
        Message sqsMessage = Message.builder().body(Json.encode(mpfSqsMessage).get()).build();
        ReceiveMessageResponse.Builder responseBuilder = ReceiveMessageResponse.builder().messages(sqsMessage);

        when(sqsClient.receiveMessage(any(ReceiveMessageRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(responseBuilder.build()));

        mpfSqsClient.receiveMessagesInMpfSqsQueue(1)
                .test()
                .awaitCount(1)
                .assertError(IllegalStateException.class);
    }

    @Test
    public void testReceiveMessagesFromSqsQueueMaxConsumerPollRecordsMaxValue() {
        long offset = 11;
        String encodedMessage = Json.encode(createMockDeciderMessage(logger)).get();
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

        MPFSqsMessage mpfSqsMessage = new MPFSqsMessage(mockKafkaConsumerRecord);
        Message sqsMessage = Message.builder().body(Json.encode(mpfSqsMessage).get()).build();
        ReceiveMessageResponse.Builder responseBuilder = ReceiveMessageResponse.builder().messages(sqsMessage);

        when(sqsClient.receiveMessage(any(ReceiveMessageRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(responseBuilder.build()));

        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getDefaultMessagePipelineConfig();
        mockMessagePipelineConfig(messagePipelineConfig.withConsumerMaxPollRecords(15));
        mpfSqsClient.defineSqsQueues(List.of(messagePipelineConfig))
                .test()
                .awaitCount(1)
                .assertNoErrors();
        ArgumentCaptor<ReceiveMessageRequest> receiveMessageCaptor = ArgumentCaptor.forClass(ReceiveMessageRequest.class);
        mpfSqsClient.receiveMessagesInMpfSqsQueue(10)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertResult(responseBuilder.build());
        verify(sqsClient, atLeastOnce()).receiveMessage(receiveMessageCaptor.capture());
        List<ReceiveMessageRequest> filteredCaptor = receiveMessageCaptor.getAllValues().stream()
                .filter(receiveMessageRequest -> receiveMessageRequest.queueUrl().equals(mockQueueUrl))
                .collect(Collectors.toList());
        ReceiveMessageRequest actualReceiveMessage = filteredCaptor.get(0);
        assertEquals(1, filteredCaptor.size());
        assertEquals(10, actualReceiveMessage.maxNumberOfMessages().intValue());
    }

    @Test
    public void testReceiveAndDecodeMessagesFromSqsQueue() {
        long offset = 11;
        String encodedMessage = Json.encode(createMockDeciderMessage(logger)).get();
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
        String messageSize = "1237345";
        mockKafkaConsumerRecord.getDelegate().record().headers()
                .add(MPF_TOTAL_MESSAGE_SIZE_HEADER, messageSize.getBytes());

        MPFSqsMessage mpfSqsMessage = new MPFSqsMessage(mockKafkaConsumerRecord);
        String receiptHandle = "receiptHandle";
        String approximateReceiveCount = "3";
        String messageId = "messageId";
        Message sqsMessage = Message.builder()
                .messageId(messageId)
                .receiptHandle(receiptHandle)
                .attributes(Map.of(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT, approximateReceiveCount))
                .body(Json.encode(mpfSqsMessage).get()).build();
        ReceiveMessageResponse.Builder responseBuilder = ReceiveMessageResponse.builder().messages(sqsMessage);

        when(sqsClient.receiveMessage(any(ReceiveMessageRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(responseBuilder.build()));

        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getDefaultMessagePipelineConfig();
        mockMessagePipelineConfig(messagePipelineConfig.withConsumerMaxPollRecords(5));
        mpfSqsClient.defineSqsQueues(List.of(messagePipelineConfig))
                .test()
                .awaitCount(1)
                .assertNoErrors();
        ArgumentCaptor<ReceiveMessageRequest> receiveMessageCaptor = ArgumentCaptor.forClass(ReceiveMessageRequest.class);
        mpfSqsClient.receiveAndDecodeMessagesFromSqs(5, 10)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertValue(val -> 1 == val.size())
                .assertValue(val -> val.get(0).value().equals(mockKafkaConsumerRecord.value()))
                .assertValue(val -> val.get(0).key().equals(mockKafkaConsumerRecord.key()))
                .assertValue(val -> getHeaderValue(val.get(0), MESSAGE_ID_HEADER).equals(messageId))
                .assertValue(val -> getHeaderValue(val.get(0), RECEIVE_COUNT_HEADER).equals(approximateReceiveCount))
                .assertValue(val -> getHeaderValue(val.get(0), INITIAL_DELAY_HEADER).equals("10"))
                .assertValue(val -> getHeaderValue(val.get(0), QUEUE_URL_HEADER).equals(mockQueueUrl))
                .assertValue(val -> getHeaderValue(val.get(0), RECEIPT_HANDLE_HEADER).equals(receiptHandle))
                .assertValue(val -> getHeaderValue(val.get(0), MPF_TOTAL_MESSAGE_SIZE_HEADER).equals(messageSize));
        verify(sqsClient, atLeastOnce()).receiveMessage(receiveMessageCaptor.capture());
        List<ReceiveMessageRequest> filteredCaptor = receiveMessageCaptor.getAllValues().stream()
                .filter(receiveMessageRequest -> receiveMessageRequest.queueUrl().equals(mockQueueUrl))
                .collect(Collectors.toList());
        ReceiveMessageRequest actualReceiveMessage = filteredCaptor.get(0);
        assertEquals(1, filteredCaptor.size());
        assertEquals(5, actualReceiveMessage.maxNumberOfMessages().intValue());
        assertEquals(mockQueueUrl, actualReceiveMessage.queueUrl());
        assertEquals(List.of(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT.toString()), actualReceiveMessage.attributeNamesAsStrings());
    }

    private String getHeaderValue(KafkaConsumerRecord<String, String> record, String headerKey) {
        return new String(record.getDelegate().record().headers().lastHeader(headerKey).value());
    }

    @Test
    public void testChangeMessageVisibility() {
        when(sqsClient.changeMessageVisibilityBatch(any(ChangeMessageVisibilityBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(ChangeMessageVisibilityBatchResponse.builder().build()));
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getDefaultMessagePipelineConfig();
        mpfSqsClient.defineSqsQueues(List.of(messagePipelineConfig))
                .test()
                .awaitCount(1)
                .assertNoErrors();
        long offset = 5;
        String encodedMessage = Json.encode(createMockDeciderMessage(logger)).get();
        KafkaConsumerRecord<String, String> record = getMockKafkaConsumerRecordWithSqsHeadersV2(encodedMessage, offset);
        ArgumentCaptor<ChangeMessageVisibilityBatchRequest> changeMessageCaptor = ArgumentCaptor.forClass(ChangeMessageVisibilityBatchRequest.class);
        mpfSqsClient.changeMessageVisibilityBatch(List.of(record, record,
                        getMockKafkaConsumerRecordWithSqsHeadersV2(encodedMessage, offset, 2, 15)))
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertResult();
        verify(sqsClient, atLeastOnce()).changeMessageVisibilityBatch(changeMessageCaptor.capture());
        List<ChangeMessageVisibilityBatchRequest> filteredCaptor = changeMessageCaptor.getAllValues().stream()
                .filter(changeMessageRequest -> changeMessageRequest.queueUrl().equals(mockQueueUrl))
                .collect(Collectors.toList());
        ChangeMessageVisibilityBatchRequest actualChangeMessages = filteredCaptor.get(0);
        assertEquals(1, filteredCaptor.size());
        assertEquals(2, actualChangeMessages.entries().size());
        // timeout = InitialDelay * 2^ReceiveCount = 2 * (2^5) = 64
        assertEquals(64, actualChangeMessages.entries().get(0).visibilityTimeout().intValue());
        verify(sqsErrorCounter, times(2)).increment();
        assertEquals(MPFSqsClient.VISIBILITY_TIMEOUT_SEC_MAX, actualChangeMessages.entries().get(1).visibilityTimeout().intValue());
    }

    @Test
    public void testChangeMessageVisibilitySetTime() {
        when(sqsClient.changeMessageVisibilityBatch(any(ChangeMessageVisibilityBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(ChangeMessageVisibilityBatchResponse.builder().build()));
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = getDefaultMessagePipelineConfig();
        mpfSqsClient.defineSqsQueues(List.of(messagePipelineConfig))
                .test()
                .awaitCount(1)
                .assertNoErrors();
        long offset = 5;
        String encodedMessage = Json.encode(createMockDeciderMessage(logger)).get();
        KafkaConsumerRecord<String, String> record = getMockKafkaConsumerRecordWithSqsHeadersV2(encodedMessage, offset);
        ArgumentCaptor<ChangeMessageVisibilityBatchRequest> changeMessageCaptor = ArgumentCaptor.forClass(ChangeMessageVisibilityBatchRequest.class);
        mpfSqsClient.changeMessageVisibilityBatch(List.of(record, record,
                        getMockKafkaConsumerRecordWithSqsHeadersV2(encodedMessage, offset, 2, 15)),
                        DEFAULT_PROCESSING_TIMEOUT_MIN * 2)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertResult();
        verify(sqsClient, atLeastOnce()).changeMessageVisibilityBatch(changeMessageCaptor.capture());
        List<ChangeMessageVisibilityBatchRequest> filteredCaptor = changeMessageCaptor.getAllValues().stream()
                .filter(changeMessageRequest -> changeMessageRequest.queueUrl().equals(mockQueueUrl))
                .collect(Collectors.toList());
        ChangeMessageVisibilityBatchRequest actualChangeMessages = filteredCaptor.get(0);
        assertEquals(1, filteredCaptor.size());
        assertEquals(2, actualChangeMessages.entries().size());
        // timeout = given timeout * 60
        assertEquals(240, actualChangeMessages.entries().get(0).visibilityTimeout().intValue());
        verify(sqsErrorCounter, times(0)).increment();
        assertEquals(240, actualChangeMessages.entries().get(1).visibilityTimeout().intValue());
    }

    @Test
    public void testChangeSomeMessageVisibility() {
        when(sqsClient.changeMessageVisibilityBatch(any(ChangeMessageVisibilityBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(ChangeMessageVisibilityBatchResponse.builder().build()));
        mpfSqsClient.defineSqsQueues(List.of(getDefaultMessagePipelineConfig()))
                .test()
                .awaitCount(1)
                .assertNoErrors();

        when(sqsClient.changeMessageVisibilityBatch(any(ChangeMessageVisibilityBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(ChangeMessageVisibilityBatchResponse.builder().build()));
        mpfSqsClient.defineSqsQueues(List.of(getDefaultMessagePipelineConfig()))
                .test()
                .awaitCount(1)
                .assertNoErrors();

        ArgumentCaptor<ChangeMessageVisibilityBatchRequest> changeMessageCaptor = ArgumentCaptor.forClass(ChangeMessageVisibilityBatchRequest.class);

        int numMessages = 17;
        Json.encode(createMockDeciderMessage(logger))
                .toSingle()
                .map(encodedMessage -> MPFControllerTest.getMockKafkaConsumerRecordWithSqsHeadersV2(encodedMessage, 0L))
                .toObservable()
                .repeat(numMessages)
                .toList()
                .flatMapCompletable(messages -> {
                    messages.addAll(getMockKafkaConsumerRecordsWithReceiveCount(logger, "2"));
                    messages.addAll(getMockKafkaConsumerRecordsWithReceiveCount(logger, "2"));
                    messages.addAll(getMockKafkaConsumerRecordsWithReceiveCount(logger, "2"));
                    messages.addAll(getMockKafkaConsumerRecordsWithReceiveCount(logger, "2"));
                    messages.addAll(getMockKafkaConsumerRecordsWithReceiveCount(logger, "2"));
                    return mpfSqsClient.changeMessageVisibilityBatch(messages);
                })
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertResult();

        verify(sqsClient, atLeastOnce()).changeMessageVisibilityBatch(changeMessageCaptor.capture());
        List<ChangeMessageVisibilityBatchRequest> filteredCaptor = changeMessageCaptor.getAllValues().stream()
                .filter(changeMessageRequest -> changeMessageRequest.queueUrl().equals(mockQueueUrl))
                .collect(Collectors.toList());
        assertEquals(3, filteredCaptor.size());
        assertEquals(10, filteredCaptor.get(0).entries().size());
        assertEquals(10, filteredCaptor.get(1).entries().size());
        assertEquals(2, filteredCaptor.get(2).entries().size());
        verify(sqsErrorCounter, times(numMessages)).increment();
    }

    @Test
    public void testNoChangeVisibilityTimeout() {
        mpfSqsClient.defineSqsQueues(List.of(getDefaultMessagePipelineConfig()))
                .test()
                .awaitCount(1)
                .assertNoErrors();

        mpfSqsClient.changeMessageVisibilityBatch(List.of())
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertResult();

        when(PropertiesUtils.isLocal()).thenReturn(true);
        String encodedMessage = Json.encode(createMockDeciderMessage(logger)).get();
        mpfSqsClient.changeMessageVisibilityBatch(List.of(getMockKafkaConsumerRecordWithSqsHeadersV2(encodedMessage, 0)))
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertResult();
        verify(sqsClient, never()).changeMessageVisibilityBatch(argThat(
                (ArgumentMatcher<ChangeMessageVisibilityBatchRequest>) arg -> arg.queueUrl().equals(mockQueueUrl)));
    }

    @Test
    public void testChangeManyMessageVisibility() {
        when(sqsClient.changeMessageVisibilityBatch(any(ChangeMessageVisibilityBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(ChangeMessageVisibilityBatchResponse.builder().build()));
        mpfSqsClient.defineSqsQueues(List.of(getDefaultMessagePipelineConfig()))
                .test()
                .awaitCount(1)
                .assertNoErrors();

        ArgumentCaptor<ChangeMessageVisibilityBatchRequest> changeMessageCaptor = ArgumentCaptor.forClass(ChangeMessageVisibilityBatchRequest.class);

        int numMessages = 27;
        Json.encode(createMockDeciderMessage(logger))
                .toSingle()
                .map(encodedMessage -> MPFControllerTest.getMockKafkaConsumerRecordWithSqsHeadersV2(encodedMessage, 0L))
                .toObservable()
                .repeat(numMessages)
                .toList()
                .flatMapCompletable(messages -> mpfSqsClient.changeMessageVisibilityBatch(messages))
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertResult();

        verify(sqsClient, atLeastOnce()).changeMessageVisibilityBatch(changeMessageCaptor.capture());
        List<ChangeMessageVisibilityBatchRequest> filteredCaptor = changeMessageCaptor.getAllValues().stream()
                .filter(changeMessageRequest -> changeMessageRequest.queueUrl().equals(mockQueueUrl))
                .collect(Collectors.toList());
        assertEquals(3, filteredCaptor.size());
        assertEquals(10, filteredCaptor.get(0).entries().size());
        assertEquals(10, filteredCaptor.get(1).entries().size());
        assertEquals(7, filteredCaptor.get(2).entries().size());
        verify(sqsErrorCounter, times(27)).increment();
    }

    @Test
    public void testChangeMessageVisibilityErrorIgnored() {
        when(sqsClient.changeMessageVisibilityBatch(any(ChangeMessageVisibilityBatchRequest.class)))
                .thenReturn(CompletableFuture.failedFuture(SqsException.builder().build()));
        mpfSqsClient.defineSqsQueues(List.of(getDefaultMessagePipelineConfig()))
                .test()
                .awaitCount(1)
                .assertNoErrors();

        ArgumentCaptor<ChangeMessageVisibilityBatchRequest> changeMessageCaptor = ArgumentCaptor.forClass(ChangeMessageVisibilityBatchRequest.class);

        String encodedMessage = Json.encode(createMockDeciderMessage(logger)).get();
        List<KafkaConsumerRecord<String, String>> records =
                List.of(MPFControllerTest.getMockKafkaConsumerRecordWithSqsHeadersV2(encodedMessage, 0L));
        mpfSqsClient.changeMessageVisibilityBatch(records)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertResult();

        when(sqsClient.changeMessageVisibilityBatch(any(ChangeMessageVisibilityBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(ChangeMessageVisibilityBatchResponse.builder()
                        .failed(BatchResultErrorEntry.builder().build()).build()));
        mpfSqsClient.changeMessageVisibilityBatch(records)
                .test()
                .awaitCount(1)
                .assertNoErrors()
                .assertResult();

        verify(sqsClient, atLeastOnce()).changeMessageVisibilityBatch(changeMessageCaptor.capture());
        List<ChangeMessageVisibilityBatchRequest> filteredCaptor = changeMessageCaptor.getAllValues().stream()
                .filter(changeMessageRequest -> changeMessageRequest.queueUrl().equals(mockQueueUrl))
                .collect(Collectors.toList());
        assertEquals(2, filteredCaptor.size());
    }

    @Test
    public void testDefineQueueslocal() {
        when(PropertiesUtils.isLocal()).thenReturn(true);

        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipeline =
                new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                        .withMaxMessageProcessingTimeInMins(DEFAULT_PROCESSING_TIMEOUT_MIN)
                        .withConsumerPollIntervalMs(DEFAULT_CONSUMER_POLL_INTERVAL_MS)
                        .withMpfSqsConfiguration(new MpfSqsConfigurationTypeDefinition()
                                .withMpfSqsRetries(MPFSqsClient.MPF_SQS_RETRIES_DEFAULT));
        mpfSqsClient.defineSqsQueues(List.of(messagePipeline))
                .test()
                .assertNoErrors()
                .assertResult();
        verify(sqsClient, times(0)).createQueue(argThat((ArgumentMatcher<CreateQueueRequest>) arg ->
                arg.queueName().contains(mockAppId)));
        verify(sqsClient, times(0)).setQueueAttributes(argThat((ArgumentMatcher<SetQueueAttributesRequest>) arg ->
                arg.queueUrl().contains(mockAppId)));
    }

    @Test
    public void testDefineQueuesNoExisting() {
        when(sqsClient.listQueues(any(ListQueuesRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(ListQueuesResponse.builder().build()));

        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipeline =
                new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                        .withMaxMessageProcessingTimeInMins(DEFAULT_PROCESSING_TIMEOUT_MIN)
                        .withConsumerPollIntervalMs(DEFAULT_CONSUMER_POLL_INTERVAL_MS)
                        .withMpfSqsConfiguration(new MpfSqsConfigurationTypeDefinition()
                                .withMpfSqsRetries(MPFSqsClient.MPF_SQS_RETRIES_DEFAULT));
        mpfSqsClient.defineSqsQueues(List.of(messagePipeline))
                .test()
                .assertNoErrors()
                .assertResult();
        verifyDlqCreation();
        verifyQueueCreation(DEFAULT_VISIBILITY_TIMEOUT_SECS, DEFAULT_RECEIVE_MESSAGE_WAIT_TIME_SECS, MPFSqsClient.MPF_SQS_RETRIES_DEFAULT);
        verify(sqsClient, times(0)).setQueueAttributes(argThat((ArgumentMatcher<SetQueueAttributesRequest>) arg ->
                arg.queueUrl().contains(mockAppId)));
    }

    @Test
    public void testDefineQueuesMaxValues() {
        when(sqsClient.listQueues(any(ListQueuesRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(ListQueuesResponse.builder().build()));

        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipeline =
                new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                        .withMaxMessageProcessingTimeInMins(800)
                        .withConsumerPollIntervalMs(30000)
                        .withMpfSqsConfiguration(new MpfSqsConfigurationTypeDefinition()
                                .withMpfSqsRetries(15));
        mpfSqsClient.defineSqsQueues(List.of(messagePipeline))
                .test()
                .assertNoErrors()
                .assertResult();
        verifyDlqCreation();
        verifyQueueCreation(String.valueOf(MPFSqsClient.VISIBILITY_TIMEOUT_SEC_MAX),
                String.valueOf(MPFSqsClient.RECEIVE_MESSAGE_WAIT_TIME_SECONDS_MAX), 15);
        verify(sqsClient, times(0)).setQueueAttributes(argThat((ArgumentMatcher<SetQueueAttributesRequest>) arg ->
                arg.queueUrl().contains(mockAppId)));
    }

    @Test
    public void testDefineQueuesMaxValuesPcEnabled() {
        when(sqsClient.listQueues(any(ListQueuesRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(ListQueuesResponse.builder().build()));

        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipeline =
                new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                        .withIsParallelConsumerEnabled(true)
                        .withParallelConsumer(new ParallelConsumer()
                                .withMaxMessageProcessingTimeInMins(800)
                                .withConsumerPollIntervalMs(30000)
                                .withMpfSqsConfiguration(new MpfSqsConfigurationTypeDefinition()
                                        .withMpfSqsRetries(15)));
        mpfSqsClient.defineSqsQueues(List.of(messagePipeline))
                .test()
                .assertNoErrors()
                .assertResult();
        verifyDlqCreation();
        verifyQueueCreation(String.valueOf(MPFSqsClient.VISIBILITY_TIMEOUT_SEC_MAX),
                String.valueOf(MPFSqsClient.RECEIVE_MESSAGE_WAIT_TIME_SECONDS_MAX), 15);
        verify(sqsClient, times(0)).setQueueAttributes(argThat((ArgumentMatcher<SetQueueAttributesRequest>) arg ->
                arg.queueUrl().contains(mockAppId)));
    }

    @Test
    public void testDefineQueuesExistingDlq() {
        when(sqsClient.listQueues(any(ListQueuesRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(ListQueuesResponse.builder().queueUrls(mockDlqUrl).build()));

        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipeline =
                new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                        .withMaxMessageProcessingTimeInMins(DEFAULT_PROCESSING_TIMEOUT_MIN)
                        .withConsumerPollIntervalMs(DEFAULT_CONSUMER_POLL_INTERVAL_MS)
                        .withMpfSqsConfiguration(new MpfSqsConfigurationTypeDefinition()
                                .withMpfSqsRetries(MPFSqsClient.MPF_SQS_RETRIES_DEFAULT));
        mpfSqsClient.defineSqsQueues(List.of(messagePipeline))
                .test()
                .assertNoErrors()
                .assertResult();
        verify(sqsClient, times(0)).createQueue(argThat((ArgumentMatcher<CreateQueueRequest>) arg ->
                arg.queueName().contains(mockAppId + DLQ_NAME_POST_APP_ID)));
        verifyQueueCreation(DEFAULT_VISIBILITY_TIMEOUT_SECS, DEFAULT_RECEIVE_MESSAGE_WAIT_TIME_SECS, MPFSqsClient.MPF_SQS_RETRIES_DEFAULT);
        verify(sqsClient, times(0)).setQueueAttributes(argThat((ArgumentMatcher<SetQueueAttributesRequest>) arg ->
                arg.queueUrl().contains(mockAppId)));
    }

    @Test
    public void testDefineQueuesExistingQueue() {
        when(sqsClient.listQueues(any(ListQueuesRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(ListQueuesResponse.builder().queueUrls(mockQueueUrl).build()));

        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipeline =
                new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                        .withMaxMessageProcessingTimeInMins(DEFAULT_PROCESSING_TIMEOUT_MIN)
                        .withConsumerPollIntervalMs(DEFAULT_CONSUMER_POLL_INTERVAL_MS)
                        .withMpfSqsConfiguration(new MpfSqsConfigurationTypeDefinition()
                                .withMpfSqsRetries(MPFSqsClient.MPF_SQS_RETRIES_DEFAULT));
        mpfSqsClient.defineSqsQueues(List.of(messagePipeline))
                .test()
                .assertNoErrors()
                .assertResult();
        verifyDlqCreation();
        verify(sqsClient, times(0)).createQueue(argThat((ArgumentMatcher<CreateQueueRequest>) arg ->
                arg.queueName().endsWith(mockAppId + SQS_QUEUE_SUFFIX)));
        verify(sqsClient, times(0)).setQueueAttributes(argThat((ArgumentMatcher<SetQueueAttributesRequest>) arg ->
                arg.queueUrl().contains(mockAppId)));
    }

    @Test
    public void testDefineQueuesBothExisting() {
        when(sqsClient.listQueues(any(ListQueuesRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(ListQueuesResponse.builder()
                        .queueUrls(mockQueueUrl, mockDlqUrl).build()));

        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipeline =
                new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                        .withMaxMessageProcessingTimeInMins(DEFAULT_PROCESSING_TIMEOUT_MIN)
                        .withConsumerPollIntervalMs(DEFAULT_CONSUMER_POLL_INTERVAL_MS)
                        .withMpfSqsConfiguration(new MpfSqsConfigurationTypeDefinition()
                                .withMpfSqsRetries(MPFSqsClient.MPF_SQS_RETRIES_DEFAULT));
        mpfSqsClient.defineSqsQueues(List.of(messagePipeline))
                .test()
                .assertNoErrors()
                .assertResult();
        verify(sqsClient, times(0)).createQueue(argThat((ArgumentMatcher<CreateQueueRequest>) argument ->
                argument.queueName().contains(mockAppId)));
    }

    @Test
    public void testDefineQueuesBothExistingPagination() {
        String pageToken = testName.getMethodName();
        String pageToken2 = pageToken + "-2";
        when(sqsClient.listQueues(any(ListQueuesRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(ListQueuesResponse.builder()
                        .nextToken(pageToken).build()))
                .thenReturn(CompletableFuture.completedFuture(ListQueuesResponse.builder()
                        .queueUrls(mockQueueUrl)
                        .nextToken(pageToken2).build()))
                .thenReturn(CompletableFuture.completedFuture(ListQueuesResponse.builder()
                        .queueUrls(mockDlqUrl).build()));

        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipeline =
                new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                        .withMaxMessageProcessingTimeInMins(DEFAULT_PROCESSING_TIMEOUT_MIN)
                        .withConsumerPollIntervalMs(DEFAULT_CONSUMER_POLL_INTERVAL_MS)
                        .withMpfSqsConfiguration(new MpfSqsConfigurationTypeDefinition()
                                .withMpfSqsRetries(MPFSqsClient.MPF_SQS_RETRIES_DEFAULT));
        mpfSqsClient.defineSqsQueues(List.of(messagePipeline))
                .test()
                .assertNoErrors()
                .assertResult();
        verify(sqsClient, times(0)).createQueue(argThat((ArgumentMatcher<CreateQueueRequest>) argument ->
                argument.queueName().contains(mockAppId)));
    }

    @Test
    public void testUpdateAllQueueAttributes() {
        when(sqsClient.listQueues(any(ListQueuesRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(ListQueuesResponse.builder()
                        .queueUrls(mockQueueUrl, mockDlqUrl).build()));

        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipeline =
                new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                        .withMaxMessageProcessingTimeInMins(3)
                        .withConsumerPollIntervalMs(7000)
                        .withMpfSqsConfiguration(new MpfSqsConfigurationTypeDefinition()
                                .withMpfSqsRetries(5));
        mpfSqsClient.defineSqsQueues(List.of(messagePipeline))
                .test()
                .assertNoErrors()
                .assertResult();
        verify(sqsClient, times(0)).createQueue(argThat((ArgumentMatcher<CreateQueueRequest>) argument ->
                argument.queueName().contains(mockAppId)));
        Map<QueueAttributeName, String> expectedUpdates = new HashMap<>();
        expectedUpdates.put(QueueAttributeName.VISIBILITY_TIMEOUT, "180");
        expectedUpdates.put(QueueAttributeName.RECEIVE_MESSAGE_WAIT_TIME_SECONDS, "7");
        expectedUpdates.put(QueueAttributeName.REDRIVE_POLICY, "5");
        verifyQueueUpdate(expectedUpdates);
    }

    @Test
    public void testUpdateAllQueueAttributesEnablePc() {
        when(sqsClient.listQueues(any(ListQueuesRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(ListQueuesResponse.builder()
                        .queueUrls(mockQueueUrl, mockDlqUrl).build()));

        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipeline =
                new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                        .withIsParallelConsumerEnabled(true)
                        .withParallelConsumer(new ParallelConsumer()
                                .withMaxMessageProcessingTimeInMins(2)
                                .withConsumerPollIntervalMs(7000)
                                .withMpfSqsConfiguration(new MpfSqsConfigurationTypeDefinition()
                                        .withMpfSqsRetries(5)));
        mpfSqsClient.defineSqsQueues(List.of(messagePipeline))
                .test()
                .assertNoErrors()
                .assertResult();
        verify(sqsClient, times(0)).createQueue(argThat((ArgumentMatcher<CreateQueueRequest>) argument ->
                argument.queueName().contains(mockAppId)));
        Map<QueueAttributeName, String> expectedUpdates = new HashMap<>();
        expectedUpdates.put(QueueAttributeName.VISIBILITY_TIMEOUT, "240");
        expectedUpdates.put(QueueAttributeName.RECEIVE_MESSAGE_WAIT_TIME_SECONDS, "7");
        expectedUpdates.put(QueueAttributeName.REDRIVE_POLICY, "5");
        verifyQueueUpdate(expectedUpdates);
    }

    @Test
    public void testUpdateSomeQueueAttributes() {
        when(sqsClient.listQueues(any(ListQueuesRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(ListQueuesResponse.builder()
                        .queueUrls(mockQueueUrl, mockDlqUrl).build()));

        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipeline =
                new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                        .withMaxMessageProcessingTimeInMins(4)
                        .withConsumerPollIntervalMs(5400)
                        .withMpfSqsConfiguration(new MpfSqsConfigurationTypeDefinition()
                                .withMpfSqsRetries(6));
        mpfSqsClient.defineSqsQueues(List.of(messagePipeline))
                .test()
                .assertNoErrors()
                .assertResult();
        verify(sqsClient, times(0)).createQueue(argThat((ArgumentMatcher<CreateQueueRequest>) argument ->
                argument.queueName().contains(mockAppId)));
        Map<QueueAttributeName, String> expectedUpdates = new HashMap<>();
        expectedUpdates.put(QueueAttributeName.VISIBILITY_TIMEOUT, "240");
        expectedUpdates.put(QueueAttributeName.REDRIVE_POLICY, "6");
        verifyQueueUpdate(expectedUpdates);
    }

    @Test
    public void testUpdateQueueAttributesEmptyGetResponse() {
        when(sqsClient.listQueues(any(ListQueuesRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(ListQueuesResponse.builder()
                        .queueUrls(mockQueueUrl, mockDlqUrl).build()));
        doReturn(CompletableFuture.completedFuture(mockGetQueueAttributeResponse(DEFAULT_INVALID_STRING,
                DEFAULT_INVALID_STRING, DEFAULT_INVALID_INT)))
                .when(sqsClient).getQueueAttributes(argThat((ArgumentMatcher<GetQueueAttributesRequest>) argument ->
                        argument.queueUrl().equals(mockQueueUrl)));

        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipeline =
                new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                        .withMaxMessageProcessingTimeInMins(DEFAULT_PROCESSING_TIMEOUT_MIN)
                        .withConsumerPollIntervalMs(DEFAULT_CONSUMER_POLL_INTERVAL_MS)
                        .withMpfSqsConfiguration(new MpfSqsConfigurationTypeDefinition()
                                .withMpfSqsRetries(MPFSqsClient.MPF_SQS_RETRIES_DEFAULT));
        mpfSqsClient.defineSqsQueues(List.of(messagePipeline))
                .test()
                .assertNoErrors()
                .assertResult();
        verify(sqsClient, times(0)).createQueue(argThat((ArgumentMatcher<CreateQueueRequest>) argument ->
                argument.queueName().contains(mockAppId)));
        Map<QueueAttributeName, String> expectedUpdates = new HashMap<>();
        expectedUpdates.put(QueueAttributeName.VISIBILITY_TIMEOUT, DEFAULT_VISIBILITY_TIMEOUT_SECS);
        expectedUpdates.put(QueueAttributeName.RECEIVE_MESSAGE_WAIT_TIME_SECONDS, DEFAULT_RECEIVE_MESSAGE_WAIT_TIME_SECS);
        expectedUpdates.put(QueueAttributeName.REDRIVE_POLICY, String.valueOf(MPFSqsClient.MPF_SQS_RETRIES_DEFAULT));
        verifyQueueUpdate(expectedUpdates);
    }

    @Test
    public void testUpdateQueueAttributesNoAttributesInGetResponse() {
        when(sqsClient.listQueues(any(ListQueuesRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(ListQueuesResponse.builder()
                        .queueUrls(mockQueueUrl, mockDlqUrl).build()));
        doReturn(CompletableFuture.completedFuture(GetQueueAttributesResponse.builder().build()))
                .when(sqsClient).getQueueAttributes(argThat((ArgumentMatcher<GetQueueAttributesRequest>) argument ->
                        argument.queueUrl().equals(mockQueueUrl)));

        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipeline =
                new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                        .withMaxMessageProcessingTimeInMins(DEFAULT_PROCESSING_TIMEOUT_MIN)
                        .withConsumerPollIntervalMs(DEFAULT_CONSUMER_POLL_INTERVAL_MS)
                        .withMpfSqsConfiguration(new MpfSqsConfigurationTypeDefinition()
                                .withMpfSqsRetries(MPFSqsClient.MPF_SQS_RETRIES_DEFAULT));
        mpfSqsClient.defineSqsQueues(List.of(messagePipeline))
                .test()
                .assertNoErrors()
                .assertResult();
        verify(sqsClient, times(0)).createQueue(argThat((ArgumentMatcher<CreateQueueRequest>) argument ->
                argument.queueName().contains(mockAppId)));
        Map<QueueAttributeName, String> expectedUpdates = new HashMap<>();
        expectedUpdates.put(QueueAttributeName.VISIBILITY_TIMEOUT, DEFAULT_VISIBILITY_TIMEOUT_SECS);
        expectedUpdates.put(QueueAttributeName.RECEIVE_MESSAGE_WAIT_TIME_SECONDS, DEFAULT_RECEIVE_MESSAGE_WAIT_TIME_SECS);
        expectedUpdates.put(QueueAttributeName.REDRIVE_POLICY, String.valueOf(MPFSqsClient.MPF_SQS_RETRIES_DEFAULT));
        verifyQueueUpdate(expectedUpdates);
    }

    @Test
    public void testDeleteSqsMessagesSuccess() {
        String receiptHandle = "ReceiptHandle";
        String messageId = "MessageID";
        String errorEncounteredTimes = "1";
        List<KafkaConsumerRecord<String, String>> records = getMockKafkaConsumerRecords(logger).stream()
                .peek(record -> {
                    Headers headers = record.getDelegate().record().headers();
                    headers.add(RECEIPT_HANDLE_HEADER, receiptHandle.getBytes());
                    headers.add(MESSAGE_ID_HEADER, messageId.getBytes());
                    headers.add(RECEIVE_COUNT_HEADER, errorEncounteredTimes.getBytes());
                }).collect(Collectors.toList());

        ArgumentCaptor<DeleteMessageBatchRequest> deleteBatchCaptor =
                ArgumentCaptor.forClass(DeleteMessageBatchRequest.class);
        when(sqsClient.deleteMessageBatch(deleteBatchCaptor.capture()))
                .thenReturn(CompletableFuture.completedFuture(DeleteMessageBatchResponse.builder().build()));

        mpfSqsClient.deleteSqsMessages(records).test().assertNoErrors();

        DeleteMessageBatchRequest capturedRequest = deleteBatchCaptor.getValue();
        assertEquals(receiptHandle, capturedRequest.entries().get(0).receiptHandle());
        assertEquals(messageId, capturedRequest.entries().get(0).id());
        verify(oneRetrySqsSuccessCounter, times(1)).increment();
    }

    @Test
    public void testDeleteManySqsMessagesSuccess() {
        List<KafkaConsumerRecord<String, String>> records = getMockKafkaConsumerRecordsWithReceiveCount(logger, "1");

        ArgumentCaptor<DeleteMessageBatchRequest> deleteBatchCaptor =
                ArgumentCaptor.forClass(DeleteMessageBatchRequest.class);
        when(sqsClient.deleteMessageBatch(deleteBatchCaptor.capture()))
                .thenReturn(CompletableFuture.completedFuture(DeleteMessageBatchResponse.builder().build()));

        mpfSqsClient.defineSqsQueues(List.of(getDefaultMessagePipelineConfig()))
                .test()
                .awaitCount(1)
                .assertNoErrors();

        int numMessages = 15;
        Observable.fromIterable(records).repeat(numMessages).toList()
                .flatMapCompletable(expandedMessages -> {
                    expandedMessages.addAll(getMockKafkaConsumerRecordsWithReceiveCount(logger, "2"));
                    expandedMessages.addAll(getMockKafkaConsumerRecordsWithReceiveCount(logger, "3"));
                    expandedMessages.addAll(getMockKafkaConsumerRecordsWithReceiveCount(logger, "3"));
                    return mpfSqsClient.deleteSqsMessages(expandedMessages);
                })
                .test().assertNoErrors();

        List<DeleteMessageBatchRequest> filteredCaptor = deleteBatchCaptor.getAllValues().stream()
                .filter(deleteRequest -> deleteRequest.queueUrl().equals(mockQueueUrl))
                .collect(Collectors.toList());
        assertEquals(2, filteredCaptor.size());
        assertEquals(10, filteredCaptor.get(0).entries().size());
        assertEquals(8, filteredCaptor.get(1).entries().size());
        verify(oneRetrySqsSuccessCounter, times(15)).increment();
        verify(twoRetrySqsSuccessCounter, times(1)).increment();
        verify(threeRetrySqsSuccessCounter, times(2)).increment();
    }

    @Test
    public void testDeleteManySqsMessagesSuccessSomeThrottlingError() {
        List<KafkaConsumerRecord<String, String>> records = getMockKafkaConsumerRecordsWithReceiveCount(logger, "1");

        ArgumentCaptor<DeleteMessageBatchRequest> deleteBatchCaptor =
                ArgumentCaptor.forClass(DeleteMessageBatchRequest.class);
        when(sqsClient.deleteMessageBatch(deleteBatchCaptor.capture()))
                .thenReturn(CompletableFuture.completedFuture(DeleteMessageBatchResponse.builder().build()));

        mpfSqsClient.defineSqsQueues(List.of(getDefaultMessagePipelineConfig()))
                .test()
                .awaitCount(1)
                .assertNoErrors();

        int numMessages = 15;
        Observable.fromIterable(records).repeat(numMessages).toList()
                .flatMapCompletable(expandedMessages -> {
                    expandedMessages.addAll(getMockKafkaConsumerRecordsWithReceiveCount(logger, "2"));
                    expandedMessages.addAll(getMockKafkaConsumerRecordsWithReceiveCount(logger, "3"));
                    expandedMessages.addAll(getMockKafkaConsumerRecordsWithReceiveCount(logger, "3"));
                    List<KafkaConsumerRecord<String, String>> withThrottlingErrors = new java.util.ArrayList<>(getMockKafkaConsumerRecords(logger));
                    withThrottlingErrors.addAll(getMockKafkaConsumerRecords(logger));
                    withThrottlingErrors.addAll(getMockKafkaConsumerRecords(logger));
                    withThrottlingErrors.addAll(getMockKafkaConsumerRecordsWithReceiveCount(logger, "2"));
                    withThrottlingErrors.forEach(record -> record.getDelegate().record().headers().add(
                                    SQS_THROTTLING_ERROR_ENCOUNTERED_HEADER, TRUE.toString().getBytes(StandardCharsets.UTF_8)
                            ));
                    expandedMessages.addAll(withThrottlingErrors);
                    return mpfSqsClient.deleteSqsMessages(expandedMessages);
                })
                .test().assertNoErrors();

        List<DeleteMessageBatchRequest> filteredCaptor = deleteBatchCaptor.getAllValues().stream()
                .filter(deleteRequest -> deleteRequest.queueUrl().equals(mockQueueUrl))
                .collect(Collectors.toList());
        assertEquals(3, filteredCaptor.size());
        assertEquals(10, filteredCaptor.get(0).entries().size());
        assertEquals(10, filteredCaptor.get(1).entries().size());
        assertEquals(2, filteredCaptor.get(2).entries().size());
        verify(oneRetrySqsSuccessCounter, times(15)).increment();
        verify(twoRetrySqsSuccessCounter, times(1)).increment();
        verify(threeRetrySqsSuccessCounter, times(2)).increment();
        verify(sqsErrorCounter, times(4)).increment();
    }

    @Test
    public void testDeleteSqsMessagesEmptyList() {
        Mockito.reset(sqsClient);
        List<KafkaConsumerRecord<String, String>> records = Collections.emptyList();

        mpfSqsClient.deleteSqsMessages(records).test().assertNoErrors();

        verify(sqsClient, never()).deleteMessageBatch(any(DeleteMessageBatchRequest.class));
    }

    @Test
    public void testDeleteSqsMessagesError() {
        String receiptHandle = "ReceiptHandle";
        String messageId = "MessageID";
        String errorEncounteredTimes = "1";
        List<KafkaConsumerRecord<String, String>> records = getMockKafkaConsumerRecords(logger).stream()
                .peek(record -> {
                    Headers headers = record.getDelegate().record().headers();
                    headers.add(RECEIPT_HANDLE_HEADER, receiptHandle.getBytes());
                    headers.add(MESSAGE_ID_HEADER, messageId.getBytes());
                    headers.add(RECEIVE_COUNT_HEADER, errorEncounteredTimes.getBytes());
                }).collect(Collectors.toList());

        mpfSqsClient.defineSqsQueues(List.of(getDefaultMessagePipelineConfig()))
                .test()
                .awaitCount(1)
                .assertNoErrors();

        ArgumentCaptor<DeleteMessageBatchRequest> deleteBatchCaptor =
                ArgumentCaptor.forClass(DeleteMessageBatchRequest.class);
        when(sqsClient.deleteMessageBatch(any(DeleteMessageBatchRequest.class)))
                .thenReturn(CompletableFuture.failedFuture(SqsException.builder().build()));

        mpfSqsClient.deleteSqsMessages(records).test().assertNoErrors();

        when(sqsClient.deleteMessageBatch(any(DeleteMessageBatchRequest.class)))
                .thenReturn(CompletableFuture.completedFuture(DeleteMessageBatchResponse.builder()
                        .failed(BatchResultErrorEntry.builder().build()).build()));

        mpfSqsClient.deleteSqsMessages(records).test().assertNoErrors();

        verify(sqsClient, atLeastOnce()).deleteMessageBatch(deleteBatchCaptor.capture());
        List<DeleteMessageBatchRequest> filteredCaptor = deleteBatchCaptor.getAllValues().stream()
                .filter(deleteRequest -> deleteRequest.queueUrl().equals(mockQueueUrl))
                .collect(Collectors.toList());
        assertEquals(2, filteredCaptor.size());
    }

    @Test
    public void testInitialCounterIncrement() {
        assertEquals(0, metricRegistry.counter(SQS_MESSAGE_SUCCESS_COUNTER, List.of(Pair.of(SQS_MESSAGE_RETRY_COUNT_TAG, "1"))).count(), 0.0);
        assertEquals(0, metricRegistry.counter(SQS_MESSAGE_SUCCESS_COUNTER, List.of(Pair.of(SQS_MESSAGE_RETRY_COUNT_TAG, "2"))).count(), 0.0);
        assertEquals(0, metricRegistry.counter(SQS_MESSAGE_SUCCESS_COUNTER, List.of(Pair.of(SQS_MESSAGE_RETRY_COUNT_TAG, "3"))).count(), 0.0);
        assertEquals(0, metricRegistry.counter(SQS_MESSAGE_ERROR_COUNTER).count(), 0.0);
        verify(sqsErrorCounter, times(1)).increment(eq(0.0));
        verify(oneRetrySqsSuccessCounter, times(1)).increment(eq(0.0));
        verify(twoRetrySqsSuccessCounter, times(1)).increment(eq(0.0));
        verify(threeRetrySqsSuccessCounter, times(1)).increment(eq(0.0));
    }

    @Test
    public void testIsMessageFromSqs() {
        KafkaConsumerRecord<String, String> record = getConsumerRecord("topic", 1, 0L, false, false);
        assertFalse(MPFSqsClient.isMessageFromSqs(record));
        record.getDelegate().record().headers().add(S3_EXCEPTION_ENCOUNTERED_HEADER, Boolean.TRUE.toString().getBytes());
        assertFalse(MPFSqsClient.isMessageFromSqs(record));
        record.getDelegate().record().headers().add(RECEIPT_HANDLE_HEADER, "receiptHandle".getBytes());
        assertTrue(MPFSqsClient.isMessageFromSqs(record));
    }

    /**
     * Verify that SQS dlq was created with expected name and max retention period
     */
    private void verifyDlqCreation() {
        String expectedSqsDlqName = String.format("%s-%s-%s-mpf-dlq", EnvironmentUtils.getCluster(),
                EnvironmentUtils.getNamespace(), mockAppId);
        verify(sqsClient, times(1)).createQueue(argThat((ArgumentMatcher<CreateQueueRequest>) argument ->
        {
            if (!argument.queueName().equals(expectedSqsDlqName))
                return false;
            return doesRetentionPeriodMatchExpected(argument.attributes().get(QueueAttributeName.MESSAGE_RETENTION_PERIOD));
        }));
    }

    /**
     * Verify that SQS queue was created with the given expected configs.
     *
     * @param expectedVisibilityTimeoutSeconds      Expected visibility timeout in seconds for created queue
     * @param expectedReceiveMessageWaitTimeSeconds Expected receive message wait time in seconds for created queue
     * @param expectedMaxReceiveCount               Expected maximum receive count for redrive policy of queue
     */
    private void verifyQueueCreation(String expectedVisibilityTimeoutSeconds,
                                     String expectedReceiveMessageWaitTimeSeconds,
                                     int expectedMaxReceiveCount) {
        String expectedSqsQueueName = String.format("%s-%s-%s-mpf", EnvironmentUtils.getCluster(),
                EnvironmentUtils.getNamespace(), mockAppId);
        verify(sqsClient, times(1)).createQueue(argThat((ArgumentMatcher<CreateQueueRequest>) argument ->
                {
                    if (!argument.queueName().equals(expectedSqsQueueName))
                        return false;
                    String actualReceiveMessageWaitTime =
                            argument.attributes().get(QueueAttributeName.RECEIVE_MESSAGE_WAIT_TIME_SECONDS);
                    if (!actualReceiveMessageWaitTime.equals(expectedReceiveMessageWaitTimeSeconds)) {
                        logger.error("Actual receive message wait time {} does not match expected {}",
                                actualReceiveMessageWaitTime, expectedReceiveMessageWaitTimeSeconds);
                        return false;
                    }
                    String actualVisibilityTimeout = argument.attributes().get(QueueAttributeName.VISIBILITY_TIMEOUT);
                    if (!actualVisibilityTimeout.equals(expectedVisibilityTimeoutSeconds)) {
                        logger.error("Actual visibility timeout {} does not match expected {}",
                                actualVisibilityTimeout, expectedVisibilityTimeoutSeconds);
                        return false;
                    }
                    if (!doesRetentionPeriodMatchExpected(argument.attributes()
                            .get(QueueAttributeName.MESSAGE_RETENTION_PERIOD)))
                        return false;
                    Map<String, String> expectedTags = new HashMap<>();
                    expectedTags.put(MPFSqsClient.TAG_CLUSTER, "local");
                    expectedTags.put(MPFSqsClient.TAG_ENVIRONMENT, "local-local");
                    expectedTags.put(MPFSqsClient.TAG_APPNAME, mockAppName);
                    if (!argument.tags().equals(expectedTags)) {
                        logger.error("Actual tags {} don't match expected tags {}", argument.tags(), expectedTags);
                        return false;
                    }
                    return doesRedrivePolicyMatchExpected(argument.attributes().get(QueueAttributeName.REDRIVE_POLICY),
                            expectedMaxReceiveCount);
                }));
    }

    /**
     * Verify that SQS queue was updated for the expected attributes and values.
     * The value of the expected redrivePolicy should be the expected maxReceiveCount.
     *
     * @param expectedUpdates Map of expected attributes and values that should be submitted for queue update.
     */
    private void verifyQueueUpdate(Map<QueueAttributeName, String> expectedUpdates) {
        Map<QueueAttributeName, String> expectedUpdatesWithoutRedrive = new HashMap<>(expectedUpdates);
        expectedUpdatesWithoutRedrive.remove(QueueAttributeName.REDRIVE_POLICY);
        verify(sqsClient, times(1)).setQueueAttributes(argThat((ArgumentMatcher<SetQueueAttributesRequest>) arg -> {
            if (!arg.queueUrl().equals(mockQueueUrl))
                return false;
            if (!expectedUpdates.keySet().equals(arg.attributes().keySet())) {
                logger.error("Different queue attributes were updated than expected. Actual {}. Expected {}",
                        arg.attributes().keySet(), expectedUpdates.keySet());
                return false;
            }
            if (expectedUpdates.containsKey(QueueAttributeName.REDRIVE_POLICY)
                    && !doesRedrivePolicyMatchExpected(arg.attributes().get(QueueAttributeName.REDRIVE_POLICY),
                    expectedUpdates.get(QueueAttributeName.REDRIVE_POLICY)))
                return false;
            Map<QueueAttributeName, String> actualUpdatesWithoutRedrive = new HashMap<>(arg.attributes());
            actualUpdatesWithoutRedrive.remove(QueueAttributeName.REDRIVE_POLICY);
            if (!expectedUpdatesWithoutRedrive.equals(actualUpdatesWithoutRedrive)) {
                logger.error("Queue attributes were update to different values than expected. Actual {}. Expected {}",
                        actualUpdatesWithoutRedrive, expectedUpdatesWithoutRedrive);
                return false;
            }
            return true;
        }));
    }

    /**
     * Returns true if the given retention period matches the expected value.
     *
     * @param actualRetention Actual retention period used when creating a queue
     * @return True if actual matches expected, false otherwise.
     */
    private boolean doesRetentionPeriodMatchExpected(String actualRetention) {
        boolean retentionPeriodsMatch = actualRetention.equals(MPFSqsClient.MESSAGE_RETENTION_PERIOD_SEC);
        if (!retentionPeriodsMatch)
            logger.error("Actual retention period {} does not match expected {}", actualRetention,
                    MPFSqsClient.MESSAGE_RETENTION_PERIOD_SEC);
        return retentionPeriodsMatch;
    }

    /**
     * Returns true if the given redrivePolicy matches the expected. If it does not match, returns false.
     *
     * @param redrivePolicyJson       Json of actual redrive policy
     * @param expectedMaxReceiveCount Expected maximum receive count
     * @return True if redrive policy contains expected values. False, otherwise.
     */
    private boolean doesRedrivePolicyMatchExpected(String redrivePolicyJson,
                                                   String expectedMaxReceiveCount) {
        return doesRedrivePolicyMatchExpected(redrivePolicyJson, Integer.parseInt(expectedMaxReceiveCount));
    }

    /**
     * Returns true if the given redrivePolicy matches the expected. If it does not match, returns false.
     *
     * @param redrivePolicyJson       Json of actual redrive policy
     * @param expectedMaxReceiveCount Expected maximum receive count
     * @return True if redrive policy contains expected values. False, otherwise.
     */
    private boolean doesRedrivePolicyMatchExpected(String redrivePolicyJson,
                                                   int expectedMaxReceiveCount) {
        JsonObject expectedRedrivePolicy = new JsonObject();
        expectedRedrivePolicy.put(MPFSqsClient.MAX_RECEIVE_COUNT_KEY, expectedMaxReceiveCount);
        expectedRedrivePolicy.put(MPFSqsClient.DEAD_LETTER_TARGET_ARN_KEY, mockDlqArn);
        boolean redrivePoliciesMatch = JsonObject.fromJson(redrivePolicyJson)
                .map(actualRedrivePolicy -> actualRedrivePolicy.equals(expectedRedrivePolicy))
                .orElse(false);
        if (!redrivePoliciesMatch)
            logger.error("Actual redrive policy {} either does not match expected maxReceiveCount {} or DLQ ARN {}",
                    redrivePolicyJson, expectedMaxReceiveCount, mockDlqArn);
        return redrivePoliciesMatch;
    }

    /**
     * Get mock get queue attribute response containing the given values.
     * If an invalid value is specified, the attribute is not returned as part of the mock response.
     *
     * @param visibilityTimeout            Visibility timeout value
     * @param receiveMessageWaitTimeInSecs receive message wait time in secs value
     * @param maxReceiveCount              max receive count value
     * @return Mocked get queue attribute response.
     */
    private GetQueueAttributesResponse mockGetQueueAttributeResponse(String visibilityTimeout,
                                                                     String receiveMessageWaitTimeInSecs,
                                                                     int maxReceiveCount) {
        JsonObject redrivePolicy = new JsonObject();
        redrivePolicy.put(MPFSqsClient.DEAD_LETTER_TARGET_ARN_KEY, mockDlqArn);
        redrivePolicy.put(MPFSqsClient.MAX_RECEIVE_COUNT_KEY, maxReceiveCount);
        Map<QueueAttributeName, String> attributes = new HashMap<>();
        if (!receiveMessageWaitTimeInSecs.equals(DEFAULT_INVALID_STRING))
            attributes.put(QueueAttributeName.RECEIVE_MESSAGE_WAIT_TIME_SECONDS, receiveMessageWaitTimeInSecs);
        if (!visibilityTimeout.equals(DEFAULT_INVALID_STRING))
            attributes.put(QueueAttributeName.VISIBILITY_TIMEOUT, visibilityTimeout);
        if (maxReceiveCount != DEFAULT_INVALID_INT)
            attributes.put(QueueAttributeName.REDRIVE_POLICY, redrivePolicy.encode().get());
        return GetQueueAttributesResponse.builder()
                .attributes(attributes)
                .build();
    }

    /**
     * Return a mock default message pipeline config
     *
     * @return mock message pipeline config with default values.
     */
    private ActionFetchAppMessageInfoMessagePipelineTypeDef getDefaultMessagePipelineConfig() {
        return new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withMpfSqsConfiguration(new MpfSqsConfigurationTypeDefinition())
                .withMaxMessageProcessingTimeInMins(DEFAULT_PROCESSING_TIMEOUT_MIN)
                .withConsumerPollIntervalMs(DEFAULT_CONSUMER_POLL_INTERVAL_MS)
                .withConsumerMaxPollRecords(5);
    }

    /**
     * Return a mock default message pipeline config with PC enabled
     *
     * @return mock message pipeline config with default values and PC enabled.
     */
    private ActionFetchAppMessageInfoMessagePipelineTypeDef getDefaultMessagePipelineConfigPcEnabled() {
        return new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                .withIsParallelConsumerEnabled(true)
                .withParallelConsumer(new ParallelConsumer()
                        .withMpfSqsConfiguration(new MpfSqsConfigurationTypeDefinition())
                        .withMaxMessageProcessingTimeInMins(DEFAULT_PROCESSING_TIMEOUT_MIN)
                        .withConsumerPollIntervalMs(DEFAULT_CONSUMER_POLL_INTERVAL_MS)
                        .withConsumerMaxPollRecords(5));
    }

    /**
     * Mock getting the given message pipeline config from the pipeline manager
     *
     * @param messagePipelineConfig message pipeline config
     */
    private void mockMessagePipelineConfig(ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig) {
        TLMessagePipeline tlMessagePipeline = mock(TLMessagePipeline.class);
        when(tlMessagePipeline.getConfig()).thenReturn(messagePipelineConfig);
        when(pipelineManager.getMessagePipelines()).thenReturn(List.of(tlMessagePipeline));
    }
}
