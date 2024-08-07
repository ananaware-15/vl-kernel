/*
 *  Copyright (C) 2023. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.adminutils.redis.TLRedisClientRegistry;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.featureflags.FeatureToggleClient;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev4.ApplicationManagerFetchAppMessageInfoResponseV4;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFPartitionGroupInfoRetriever;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.timer.rx.TimerClientRxImpl;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.utils.MPFPayloadScanner;
import com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils;
import com.tracelink.dnp.sdk.redis.RedisClientHolder;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.wv.utils.common.util.AwsUtils;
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
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.APP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.KAFKA_ERROR_THROWN;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.TOPIC;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockRecordMetadata;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_PARTITION_GROUP;
import static junit.framework.TestCase.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.contains;
import static org.mockito.ArgumentMatchers.eq;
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
import static org.powermock.api.mockito.PowerMockito.whenNew;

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
@PrepareForTest({ClassLoader.class, TimerClientRxImpl.class,
        KafkaProducer.class, Producer.class, MPFConfigRetriever.class, MPFMessagePipelineManagerRegistry.class,
        DefaultMetricRegistry.class, DnpContextBuilder.class, FeatureToggleClient.class, TLRedisClientRegistry.class,
        RequestMessageUtils.class, AwsUtils.class, NotificationMessageUtils.class , RedisClientHolder.class,
        MPFPayloadScanner.class, MPFPartitionGroupInfoRetriever.class, MultiRegionMessageUtils.class,
        EnvironmentUtils.class})
public class MPFKafkaProducerTest {

    private static ContextLogger contextLogger;
    private MPFPartitionGroupInfoRetriever configRetriever;
    private static KafkaProducer<Object, String> kafkaProducer;
    private static TLKafkaProducer mpfKafkaProducer;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.printf("**** Begin Test %s%n", MPFKafkaProducerTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.printf("**** End Test %s%n", MPFKafkaProducerTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        MPFTestBaseHelper.initMetricsMocks();
        MPFTestBaseHelper.initMocks(false);
        Vertx vertx = Vertx.vertx();

        ClassLoader classLoader = mock(ClassLoader.class);
        Class clazz = ApplicationManagerFetchAppMessageInfoResponseV4.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);

        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        ModuleContext moduleContext = ModuleContext.builder(config).withModuleClassLoader(classLoader).build();

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));

        TimerClientRxImpl timerClientRx = mock(TimerClientRxImpl.class);
        mockStatic(TimerClientRxImpl.class);
        whenNew(TimerClientRxImpl.class).withAnyArguments().thenReturn(timerClientRx);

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

        mockStatic(MPFPartitionGroupInfoRetriever.class);
        configRetriever = mock(MPFPartitionGroupInfoRetriever.class);
        when(MPFPartitionGroupInfoRetriever.getInstance()).thenReturn(configRetriever);

        mockStatic(MultiRegionMessageUtils.class);
        when(MultiRegionMessageUtils.getAvailableTLRegions(any(ContextLogger.class)))
                .thenReturn(Single.just(Collections.emptyList()));
        when(MultiRegionMessageUtils.getCurrentTLRegion(any(ContextLogger.class)))
                .thenReturn(Single.just(Optional.empty()));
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
        verify(configRetriever).incrementProducerPartitionCounter(eq(TOPIC), eq(DEFAULT_PARTITION_GROUP), anyInt(), eq(APP_NAME),
                eq("10.0 KB - 50.0 KB"));
    }

    @Test
    public void handleKafkaTransactionUnknownCallingApp() {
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
        verify(configRetriever).incrementProducerPartitionCounter(eq(TOPIC), eq(DEFAULT_PARTITION_GROUP), anyInt(), eq("unknown"),
                eq("10.0 KB - 50.0 KB"));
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
        verify(configRetriever).incrementProducerPartitionCounter(eq(TOPIC), eq(DEFAULT_PARTITION_GROUP), anyInt(), eq(APP_NAME),
                eq("10.0 KB - 50.0 KB"));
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
        verify(configRetriever).incrementProducerPartitionCounter(eq(TOPIC), eq(DEFAULT_PARTITION_GROUP), anyInt(), eq(APP_NAME),
                eq("10.0 KB - 50.0 KB"));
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
        retVal.add(new KafkaOutboundMessageWrapper(TOPIC,
                Json.encode(new MPFIntermediateMessageV2(createMockDeciderMessage(contextLogger)).withMessageStateHolder(null)), "", 0,
                new PartitionGroupConfiguration().withPartitionGroupName(DEFAULT_PARTITION_GROUP), callingAppName, 1023L, "10.0 KB - 50.0 KB"));
        return retVal;
    }

    private KafkaConsumerRecords<String, String> getMockKafkaConsumerRecords() {
        TopicPartition topicPartition = new TopicPartition(TOPIC, PARTITION);
        ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(TOPIC, PARTITION, 0L, KEY,
                Json.encode(new MPFIntermediateMessageV2(createMockDeciderMessage(contextLogger)).withMessageStateHolder(null)));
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
}

