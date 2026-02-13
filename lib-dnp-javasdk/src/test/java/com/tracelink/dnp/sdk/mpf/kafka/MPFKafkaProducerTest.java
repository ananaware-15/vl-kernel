/*
 *  Copyright (C) 2024. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ApplicationManagerFetchAppMessageInfoResponseV6;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.utils.MPFPayloadScanner;
import com.tracelink.dnp.sdk.mpf.utils.MPFRedisClient;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.VertxHelper;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.wv.utils.common.util.AwsUtils;
import io.micrometer.core.instrument.Counter;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordsImpl;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecords;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InvalidPidMappingException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.record.CompressionType;
import org.junit.After;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.mockito.ArgumentCaptor;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

import static com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpActivityProcessorRxV2Test.KB_TO_MB_SIZE_BUCKET;
import static com.tracelink.dnp.sdk.handlers.messages.v2.rx.DnpActivityProcessorRxV2Test.SMALL_SIZE_BUCKET;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.APP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.KAFKA_ERROR_THROWN;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.TOPIC;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockRecordMetadata;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.MPF_TARGET_APP_HEADER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_CALLING_APP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PARTITION_GROUP_NAME_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PARTITION_NUMBER_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PRODUCER_BYTES_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_PRODUCER_PARTITION_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_SIZE_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MESSAGE_TOPIC_NAME_TAG;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_PARTITION_GROUP;
import static junit.framework.TestCase.assertEquals;
import static junit.framework.TestCase.assertNotNull;
import static junit.framework.TestCase.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doNothing;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.verifyStatic;

/**
 * Test class for MPFKafkaProducer.
 * <p>
 * Create 04NOV2021
 *
 * @author alyman
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({ClassLoader.class, KafkaProducer.class, EnvironmentUtils.class,
        MPFConfigRetriever.class, MPFMessagePipelineManagerRegistry.class, DefaultMetricRegistry.class,
        DnpContextBuilder.class, FeatureToggleClient.class, TLRedisClientRegistry.class,
        AwsUtils.class,  RedisClientHolder.class, MPFPayloadScanner.class, MPFRedisClient.class})
public class MPFKafkaProducerTest {

    private static ContextLogger contextLogger;
    private static KafkaProducer<Object, String> kafkaProducer;
    private static TLKafkaProducer mpfKafkaProducer;
    private static MetricRegistry metricRegistry;
    private Counter messageCounter;
    private Counter bytesCounter;
    private double startMessageCount;
    private double startByteCount;
    private static final long TOTAL_MESSAGE_SIZE = 1023L;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", MPFKafkaProducerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
        MPFTestBaseHelper.beforeAll();
    }

    @AfterClass
    public static void after() {
        MPFTestBaseHelper.afterAll();
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", MPFKafkaProducerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        MPFTestBaseHelper.initRedisMocks();
        MPFTestBaseHelper.initMetricsMocks();
        MPFTestBaseHelper.initMocks(false);
        Vertx vertx = VertxHelper.getVertx();

        ClassLoader classLoader = mock(ClassLoader.class);
        Class clazz = ApplicationManagerFetchAppMessageInfoResponseV6.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);

        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        ModuleContext moduleContext = ModuleContext.builder(config).withModuleClassLoader(classLoader).build();

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));

        Producer<Object, String> producer = mock(Producer.class);
        doNothing().when(producer).sendOffsetsToTransaction(any(Map.class), anyString());

        io.vertx.kafka.client.producer.KafkaProducer<Object, String> kafkaProducerDelegate =
                mock(io.vertx.kafka.client.producer.KafkaProducer.class);
        when(kafkaProducerDelegate.unwrap()).thenReturn(producer);

        kafkaProducer = mock(KafkaProducer.class);
        when(kafkaProducer.rxInitTransactions()).thenReturn(Completable.complete());
        when(kafkaProducer.rxBeginTransaction()).thenReturn(Completable.complete());
        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class))).thenReturn(Single.just(getMockRecordMetadata()));
        when(kafkaProducer.rxCommitTransaction()).thenReturn(Completable.complete());
        when(kafkaProducer.rxAbortTransaction()).thenReturn(Completable.complete());
        when(kafkaProducer.getDelegate()).thenReturn(kafkaProducerDelegate);

        mockStatic(KafkaProducer.class);
        when(KafkaProducer.create(any(Vertx.class), anyMap())).thenReturn((KafkaProducer) kafkaProducer);

        MPFKafkaProducer.init(vertx, moduleContext);
        mpfKafkaProducer = MPFKafkaProducer.getInstance();
        mpfKafkaProducer.createKafkaProducer().subscribe();

        metricRegistry = new MetricRegistry();
        messageCounter = getProducerMessageCounter(TOPIC, DEFAULT_PARTITION_GROUP, PARTITION, APP_NAME,
                SMALL_SIZE_BUCKET);

        startMessageCount = messageCounter.count();
        bytesCounter = getProducerBytesCounter(TOPIC, DEFAULT_PARTITION_GROUP, PARTITION, APP_NAME);
        startByteCount = bytesCounter.count();
    }

    @After
    public void afterEach() throws Exception {
        mpfKafkaProducer.dispose();
    }

    @Test
    public void handleKafkaTransaction() {
        mpfKafkaProducer.publishKafkaMessages(getOutgoingMessages(), getMockKafkaConsumerRecord(),
                        contextLogger)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(kafkaProducer, never()).rxInitTransactions();
        verify(kafkaProducer, never()).rxBeginTransaction();
        verify(kafkaProducer, atLeastOnce()).rxSend(any(KafkaProducerRecord.class));
        verify(kafkaProducer, never()).rxCommitTransaction();
        verify(contextLogger, never()).info(contains("handleKafkaTransaction"));
        assertEquals(1, messageCounter.count() - startMessageCount, 0.0);
        assertEquals(TOTAL_MESSAGE_SIZE, bytesCounter.count() - startByteCount, 0.0);
    }

    @Test
    public void publishMultipleKafkaMessages() {
        ArgumentCaptor<KafkaProducerRecord<Object, String>> sendCaptor = ArgumentCaptor.forClass(KafkaProducerRecord.class);
        long otherTotalMessageSize = 1024L * 512L;
        long otherTotalMessageSize2 = 1000L * 400L;
        List<KafkaOutboundMessageWrapper> outgoingMessages = getOutgoingMessages();
        outgoingMessages.add(KafkaOutboundMessageWrapper.builder()
                .withTopicName(TOPIC)
                .withKafkaMessageJson(Json.encode(new MPFIntermediateMessageV2(createMockDeciderMessage(contextLogger))
                        .withMessageStateHolder(null).getMessage()))
                .withMessageType("")
                .withPauseDuration(0)
                .withPartitionGroupConfiguration(new PartitionGroupConfiguration().withPartitionGroupName(DEFAULT_PARTITION_GROUP))
                .withCallingAppName("unknown")
                .withTotalMessageSize(otherTotalMessageSize)
                .withMessageSizeBucket(KB_TO_MB_SIZE_BUCKET)
                .build());
        outgoingMessages.add(KafkaOutboundMessageWrapper.builder()
                .withTopicName(TOPIC)
                .withKafkaMessageJson(Json.encode(new MPFIntermediateMessageV2(createMockDeciderMessage(contextLogger))
                        .withMessageStateHolder(null).getMessage()))
                .withMessageType("")
                .withPauseDuration(0)
                .withPartitionGroupConfiguration(new PartitionGroupConfiguration().withPartitionGroupName(DEFAULT_PARTITION_GROUP))
                .withCallingAppName("unknown")
                .withTotalMessageSize(otherTotalMessageSize2)
                .withMessageSizeBucket(KB_TO_MB_SIZE_BUCKET)
                .build());
        Counter otherMessageCounter = getProducerMessageCounter(TOPIC, DEFAULT_PARTITION_GROUP, PARTITION, "unknown",
                KB_TO_MB_SIZE_BUCKET);
        Counter otherBytesCounter = getProducerBytesCounter(TOPIC, DEFAULT_PARTITION_GROUP, PARTITION, "unknown");
        double otherStartMessageCount = otherMessageCounter.count();
        double otherStartByteCount = otherBytesCounter.count();
        mpfKafkaProducer.publishKafkaMessages(outgoingMessages, getMockKafkaConsumerRecord(),
                        contextLogger)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(kafkaProducer, never()).rxInitTransactions();
        verify(kafkaProducer, never()).rxBeginTransaction();
        verify(kafkaProducer, times(3)).rxSend(sendCaptor.capture());
        verify(kafkaProducer, never()).rxCommitTransaction();
        verify(contextLogger, never()).info(contains("handleKafkaTransaction"));
        assertEquals(1, messageCounter.count() - startMessageCount, 0.0);
        assertEquals(TOTAL_MESSAGE_SIZE, bytesCounter.count() - startByteCount, 0.0);
        assertEquals(2, otherMessageCounter.count() - otherStartMessageCount, 0.0);
        assertEquals(otherTotalMessageSize + otherTotalMessageSize2, otherBytesCounter.count() - otherStartByteCount, 0.0);

        List<KafkaProducerRecord<Object, String>> sends = sendCaptor.getAllValues();
        assertTrue(sends.stream().allMatch(record ->
                Objects.isNull(record.getDelegate().record().headers().lastHeader(MPF_TARGET_APP_HEADER))));
    }

    @Test
    public void publishKafkaRecordTargetApp() {
        ArgumentCaptor<KafkaProducerRecord<Object, String>> sendCaptor = ArgumentCaptor.forClass(KafkaProducerRecord.class);
        KafkaOutboundMessageWrapper wrapper = KafkaOutboundMessageWrapper.builder()
                .withTopicName(TOPIC)
                .withKafkaMessageJson(Json.encode(new MPFIntermediateMessageV2(createMockDeciderMessage(contextLogger))
                        .withMessageStateHolder(null).getMessage()))
                .withMessageType("")
                .withPauseDuration(0)
                .withPartitionGroupConfiguration(new PartitionGroupConfiguration().withPartitionGroupName(DEFAULT_PARTITION_GROUP))
                .withCallingAppName("unknown")
                .withTotalMessageSize(1023)
                .withMessageSizeBucket(KB_TO_MB_SIZE_BUCKET)
                .withTargetApplication(APP_NAME)
                .build();
        mpfKafkaProducer.publishKafkaMessage(wrapper)
                        .test()
                        .awaitCount(1)
                        .assertNoErrors();

        verify(kafkaProducer).rxSend(sendCaptor.capture());
        KafkaProducerRecord<Object, String> send = sendCaptor.getValue();
        Header header = send.getDelegate().record().headers().lastHeader(MPF_TARGET_APP_HEADER);
        assertNotNull(header);
        assertEquals(APP_NAME, new String(header.value()));
    }

    @Test
    public void handleKafkaTransactionUnknownCallingApp() {
        messageCounter = getProducerMessageCounter(TOPIC, DEFAULT_PARTITION_GROUP, PARTITION, "unknown",
                SMALL_SIZE_BUCKET);
        bytesCounter = getProducerBytesCounter(TOPIC, DEFAULT_PARTITION_GROUP, PARTITION, "unknown");
        startMessageCount = messageCounter.count();
        startByteCount = bytesCounter.count();
        mpfKafkaProducer.publishKafkaMessages(getOutgoingMessagesWithCallingAppName(null), getMockKafkaConsumerRecord(),
                        contextLogger)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(kafkaProducer, never()).rxInitTransactions();
        verify(kafkaProducer, never()).rxBeginTransaction();
        verify(kafkaProducer, atLeastOnce()).rxSend(any(KafkaProducerRecord.class));
        verify(kafkaProducer, never()).rxCommitTransaction();
        verify(contextLogger, never()).info(contains("handleKafkaTransaction"));
        assertEquals(1, messageCounter.count() - startMessageCount, 0.0);
        assertEquals(TOTAL_MESSAGE_SIZE, bytesCounter.count() - startByteCount, 0.0);
    }

    @Test
    public void kafkaPidMappingFailureTest_rxSend() {
        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class)))
                .thenReturn(Single.error(new InvalidPidMappingException(KAFKA_ERROR_THROWN)))
                .thenReturn(Single.just(getMockRecordMetadata()));

        mpfKafkaProducer.publishKafkaMessages(getOutgoingMessages(), getMockKafkaConsumerRecord(),
                        contextLogger)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(kafkaProducer, never()).rxInitTransactions();
        verify(kafkaProducer, never()).rxBeginTransaction();
        verify(kafkaProducer, times(2)).rxSend(any(KafkaProducerRecord.class));
        verify(kafkaProducer, never()).rxAbortTransaction();
        verify(kafkaProducer, never()).rxCommitTransaction();
        assertEquals(1, messageCounter.count() - startMessageCount, 0.0);
        assertEquals(TOTAL_MESSAGE_SIZE, bytesCounter.count() - startByteCount, 0.0);
    }

    @Test
    public void kafkaPidMappingFailureTest_rxBeginTransaction() {
        when(kafkaProducer.rxBeginTransaction())
                .thenReturn(Completable.error(new InvalidPidMappingException(KAFKA_ERROR_THROWN)))
                .thenReturn(Completable.complete());

        mpfKafkaProducer.publishKafkaMessages(getOutgoingMessages(), getMockKafkaConsumerRecord(),
                        contextLogger)
                .test()
                .awaitCount(1)
                .assertNoErrors();

        verify(kafkaProducer, never()).rxInitTransactions();
        verify(kafkaProducer, never()).rxBeginTransaction();
        verify(kafkaProducer, times(1)).rxSend(any(KafkaProducerRecord.class));
        verify(kafkaProducer, never()).rxAbortTransaction();
        verify(kafkaProducer, never()).rxCommitTransaction();
        assertEquals(1, messageCounter.count() - startMessageCount, 0.0);
        assertEquals(TOTAL_MESSAGE_SIZE, bytesCounter.count() - startByteCount, 0.0);
    }

    @Test
    public void validCompressionTypeTest() {
        mockStatic(EnvironmentUtils.class);
        when(EnvironmentUtils.getMessageProducerCompressionType()).thenReturn(CompressionType.GZIP.name);

        ArgumentCaptor<Map<String, String>> configCaptor = ArgumentCaptor.forClass(Map.class);
        // dispose of producer created in beforeEach()
        mpfKafkaProducer.dispose();
        mpfKafkaProducer.createKafkaProducer()
                .test()
                .assertNoErrors();
        verifyStatic(KafkaProducer.class, times(2));
        KafkaProducer.create(any(Vertx.class), configCaptor.capture());
        Map<String, String> config = configCaptor.getValue();
        assertEquals(config.get("compression.type"), CompressionType.GZIP.name);
    }

    @Test
    public void invalidCompressionTypeTest() {
        mockStatic(EnvironmentUtils.class);
        when(EnvironmentUtils.getMessageProducerCompressionType()).thenReturn("invalid");

        ArgumentCaptor<Map<String, String>> configCaptor = ArgumentCaptor.forClass(Map.class);

        mpfKafkaProducer.dispose();
        mpfKafkaProducer.createKafkaProducer()
                .test()
                .assertNoErrors();
        verifyStatic(KafkaProducer.class, times(2));
        KafkaProducer.create(any(Vertx.class), configCaptor.capture());
        Map<String, String> config = configCaptor.getValue();
        assertEquals(config.get("compression.type"), CompressionType.LZ4.name);
    }

    @Test
    public void snappyCompressionTypeTest() {
        mockStatic(EnvironmentUtils.class);
        when(EnvironmentUtils.getMessageProducerCompressionType()).thenReturn(CompressionType.SNAPPY.name);

        ArgumentCaptor<Map<String, String>> configCaptor = ArgumentCaptor.forClass(Map.class);

        mpfKafkaProducer.dispose();
        mpfKafkaProducer.createKafkaProducer()
                .test()
                .assertNoErrors();
        verifyStatic(KafkaProducer.class, times(2));
        KafkaProducer.create(any(Vertx.class), configCaptor.capture());
        Map<String, String> config = configCaptor.getValue();
        assertEquals(config.get("compression.type"), CompressionType.LZ4.name);
    }

    @Test
    public void raceConditionTest() {
        mpfKafkaProducer.dispose();
        Completable completable1 = mpfKafkaProducer.createKafkaProducer();
        Completable completable2 = mpfKafkaProducer.createKafkaProducer();
        Completable completable3 = mpfKafkaProducer.createKafkaProducer();
        Completable.merge(List.of(completable1, completable2, completable3))
                .test()
                .assertNoErrors();

        // Called once in the beforeEach() and then once again after being disposed
        verifyStatic(KafkaProducer.class, times(2));
        KafkaProducer.create(any(Vertx.class), anyMap());
    }

    private List<KafkaOutboundMessageWrapper> getOutgoingMessages() {
        return getOutgoingMessagesWithCallingAppName(APP_NAME);
    }

    private List<KafkaOutboundMessageWrapper> getOutgoingMessagesWithCallingAppName(String callingAppName) {
        List<KafkaOutboundMessageWrapper> retVal = new ArrayList<>();
        retVal.add(KafkaOutboundMessageWrapper.builder()
                .withTopicName(TOPIC)
                .withKafkaMessageJson(Json.encode(new MPFIntermediateMessageV2(createMockDeciderMessage(contextLogger))
                        .withMessageStateHolder(null).getMessage()))
                .withMessageType("")
                .withPauseDuration(0)
                .withPartitionGroupConfiguration(new PartitionGroupConfiguration().withPartitionGroupName(DEFAULT_PARTITION_GROUP))
                .withCallingAppName(callingAppName)
                .withTotalMessageSize(TOTAL_MESSAGE_SIZE)
                .withMessageSizeBucket(SMALL_SIZE_BUCKET)
                .build());
        return retVal;
    }

    private KafkaConsumerRecords<String, String> getMockKafkaConsumerRecords() {
        TopicPartition topicPartition = new TopicPartition(TOPIC, PARTITION);
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(TOPIC, PARTITION, 0L, KEY,
                Json.encode(new MPFIntermediateMessageV2(createMockDeciderMessage(contextLogger)).withMessageStateHolder(null).getMessage()));
        List<ConsumerRecord<String, String>> consumerRecordList = new ArrayList<>();
        consumerRecordList.add(consumerRecord);
        Map<TopicPartition, List<ConsumerRecord<String, String>>> consumerRecordsMap = new HashMap<>();
        consumerRecordsMap.put(topicPartition, consumerRecordList);
        ConsumerRecords<String, String> consumerRecords = new ConsumerRecords<>(consumerRecordsMap);
        io.vertx.kafka.client.consumer.KafkaConsumerRecords<String, String> records =
                new KafkaConsumerRecordsImpl<>(consumerRecords);
        return new KafkaConsumerRecords<>(records);
    }

    private KafkaConsumerRecord<String, String> getMockKafkaConsumerRecord() {
        return getMockKafkaConsumerRecords().recordAt(0);
    }

    /**
     * Retrieves a counter with given tags for number of messages published to a partition.
     *
     * @param topic          The name of the Kafka topic.
     * @param partitionGroup The name of the partition group.
     * @param partition      The number of the Kafka partition.
     * @param callingAppName The name of the calling application.
     * @param bucketSize     The size bucket of the message.
     * @return A counter from the metric registry tagged with the specified parameters.
     */
    private Counter getProducerMessageCounter(String topic, String partitionGroup, int partition,
                                              String callingAppName, String bucketSize) {
        // Return the counter from the metricRegistry with the given tags
        Map<String, String> tags = new HashMap<>();
        tags.put(MESSAGE_TOPIC_NAME_TAG, topic);
        tags.put(MESSAGE_PARTITION_GROUP_NAME_TAG, partitionGroup);
        tags.put(MESSAGE_PARTITION_NUMBER_TAG, String.valueOf(partition));
        tags.put(MESSAGE_CALLING_APP_NAME_TAG, callingAppName);
        tags.put(MESSAGE_SIZE_TAG, bucketSize);
        return metricRegistry.counter(MESSAGE_PRODUCER_PARTITION_COUNTER, tags);
    }

    /**
     * Retrieves a counter from the metric registry that tracks the number of bytes
     * produced by the Kafka producer for a specific topic, partition group, and partition.
     *
     * @param topic          The name of the Kafka topic.
     * @param partitionGroup The name of the partition group.
     * @param partition      The number of the Kafka partition.
     * @param callingAppName The name of the calling application.
     * @return A counter from the metric registry tagged with the specified parameters.
     */
    private Counter getProducerBytesCounter(String topic, String partitionGroup, int partition, String callingAppName) {
        Map<String, String> tags = new HashMap<>();
        tags.put(MESSAGE_TOPIC_NAME_TAG, topic);
        tags.put(MESSAGE_PARTITION_GROUP_NAME_TAG, partitionGroup);
        tags.put(MESSAGE_PARTITION_NUMBER_TAG, String.valueOf(partition));
        tags.put(MESSAGE_CALLING_APP_NAME_TAG, callingAppName);
        return metricRegistry.counter(MESSAGE_PRODUCER_BYTES_COUNTER, tags);
    }
}

