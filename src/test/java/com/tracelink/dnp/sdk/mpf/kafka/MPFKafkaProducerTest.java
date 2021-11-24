/*
 *  Copyright (C) 2021. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.adminutils.test.UnitTestUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev1.ApplicationManagerFetchAppMessageInfoResponseV1;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.timer.rx.TimerClientRxImpl;
import com.tracelink.dnp.sdk.mpf.message.KafkaOutboundMessageWrapper;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;

import org.apache.commons.lang3.tuple.Pair;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.errors.InvalidPidMappingException;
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

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordsImpl;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecords;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;

import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONSUMER_GROUP_NAME;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONSUMER_MAX_POLL_RECORDS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.CONSUMER_POLL_INTERVAL_MS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.KAFKA_ERROR_THROWN;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.MAX_MESSAGE_PROCESSING_TIME_IN_MINS;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.TOPIC;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMPFKafkaMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockRecordMetadata;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doNothing;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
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
        "javax.xml.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({MPFKafkaProducer.class,
        ProducerRegistry.class, ClassLoader.class, TimerClientRxImpl.class,
        KafkaProducer.class, Producer.class})
public class MPFKafkaProducerTest extends MPFTestBaseHelper {

    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;

    private static ProducerRegistry producerRegistry;
    private static TimerClientRxImpl timerClientRx;

    private static KafkaProducer kafkaProducer;
    private static io.vertx.kafka.client.producer.KafkaProducer kafkaProducerDelegate;
    private static Producer producer;
    private static MPFKafkaProducer mpfKafkaProducer;
    private static MPFKafkaProducer spiedMpfKafkaProducer;

    private static ClassLoader classLoader;

    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", MPFKafkaProducerTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", MPFKafkaProducerTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        init();
        Vertx vertx = Vertx.vertx();

        classLoader = mock(ClassLoader.class);
        Class clazz = ApplicationManagerFetchAppMessageInfoResponseV1.class;
        PowerMockito.when(classLoader.loadClass(anyString())).thenReturn(clazz);

        io.vertx.core.json.JsonObject config = new io.vertx.core.json.JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.builder(config).withModuleClassLoader(classLoader).build();

        contextLogger = spy(UnitTestUtils.createUnitTestLogger(getClass()));

        timerClientRx = mock(TimerClientRxImpl.class);
        mockStatic(TimerClientRxImpl.class);
        whenNew(TimerClientRxImpl.class).withAnyArguments().thenReturn(timerClientRx);

        producer = mock(Producer.class);
        doNothing().when(producer).sendOffsetsToTransaction(any(Map.class), anyString());

        kafkaProducerDelegate = mock(io.vertx.kafka.client.producer.KafkaProducer.class);
        when(kafkaProducerDelegate.unwrap()).thenReturn(producer);

        kafkaProducer = mock(KafkaProducer.class);
        when(kafkaProducer.rxInitTransactions()).thenReturn(Completable.complete());
        when(kafkaProducer.rxBeginTransaction()).thenReturn(Completable.complete());
        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class))).thenReturn(Single.just(getMockRecordMetadata()));
        when(kafkaProducer.rxCommitTransaction()).thenReturn(Completable.complete());
        when(kafkaProducer.rxAbortTransaction()).thenReturn(Completable.complete());
        when(kafkaProducer.getDelegate()).thenReturn(kafkaProducerDelegate);

        mockStatic(KafkaProducer.class);
        when(KafkaProducer.create(any(Vertx.class), anyMap())).thenReturn(kafkaProducer);

        producerRegistry = mock(ProducerRegistry.class);
        when(producerRegistry.getKafkaProducer()).thenReturn(Single.just(kafkaProducer));
        mockStatic(ProducerRegistry.class);
        when(ProducerRegistry.getInstance()).thenReturn(producerRegistry);

        Set<String> topicsToPoll = new HashSet<>(Collections.singletonList(TOPIC));
        MPFKafkaConfig consumerConfig = new MPFKafkaConfig()
                .withConsumerGroupName(CONSUMER_GROUP_NAME)
                .withConsumerMaxPollRecords(CONSUMER_MAX_POLL_RECORDS)
                .withConsumerPollIntervalMs(CONSUMER_POLL_INTERVAL_MS)
                .withMaxMessageProcessingTimeInMins(MAX_MESSAGE_PROCESSING_TIME_IN_MINS)
                .withTopicsToPoll(topicsToPoll);

        MPFKafkaProducer.init(vertx, moduleContext, consumerConfig);
        mpfKafkaProducer = MPFKafkaProducer.getInstance();
        mpfKafkaProducer.createKafkaProducer("127.0.0.1:9092").subscribe();

        spiedMpfKafkaProducer = spy(mpfKafkaProducer);
    }

    @Test
    public void handleKafkaTransaction() {
        spiedMpfKafkaProducer.handleKafkaTransaction(getOutgoingMessages(), getMockKafkaConsumerRecord(),
                        contextLogger)
                .test()
                .awaitCount(1)
                .assertResult(false);

        verify(kafkaProducer, times(1)).rxInitTransactions();
        verify(kafkaProducer, atLeastOnce()).rxBeginTransaction();
        verify(kafkaProducer, atLeastOnce()).rxSend(any(KafkaProducerRecord.class));
        verify(kafkaProducer, atLeastOnce()).rxCommitTransaction();
    }

    @Test
    public void kafkaPidMappingFailureTest_rxSend() throws InterruptedException {
        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class)))
                .thenReturn(Single.error(new InvalidPidMappingException(KAFKA_ERROR_THROWN)))
                .thenReturn(Single.just(getMockRecordMetadata()));

        spiedMpfKafkaProducer.handleKafkaTransaction(getOutgoingMessages(), getMockKafkaConsumerRecord(),
                        contextLogger)
                .test()
                .awaitCount(1)
                .assertResult(false);

        /*verify(kafkaConsumer, times(1)).toObservable();
        verify(kafkaConsumer, times(1)).resume();
        verify(kafkaConsumer, times(1)).pause();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(mpfs3HelperImpl, never()).getMPFMessageFromS3(any(MPFKafkaMessageInternal.class),
                any(MPFContextReqsCarrier.class), any(Timer.Sample.class));
        verify(mpfs3HelperImpl, atLeastOnce()).saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class));*/

        verify(kafkaProducer, times(2)).rxInitTransactions();
        verify(kafkaProducer, times(2)).rxBeginTransaction();
        verify(kafkaProducer, times(3)).rxSend(any(KafkaProducerRecord.class));
        verify(kafkaProducer, never()).rxAbortTransaction();
        verify(kafkaProducer, times(1)).rxCommitTransaction();
    }

    @Test
    public void kafkaPidMappingFailureTest_rxBeginTransaction() throws InterruptedException {
        // assertFalse(spiedMpfConsumer.isShuttingDown());
        when(kafkaProducer.rxBeginTransaction())
                .thenReturn(Completable.error(new InvalidPidMappingException(KAFKA_ERROR_THROWN)))
                .thenReturn(Completable.complete());

        /*spiedMpfConsumer.startPoll(true)
                .test()
                .assertResult()
                .await(TIME_TO_AWAIT, TimeUnit.SECONDS);

        spiedMpfConsumer.stopPoll();

        Thread.sleep(TIME_TO_SLEEP);*/

        /*verify(kafkaConsumer, times(1)).toObservable();
        verify(kafkaConsumer, times(1)).resume();
        verify(kafkaConsumer, times(1)).pause();
        verify(kafkaConsumer, times(1)).rxSubscribe(anySet());
        verify(mpfs3HelperImpl, never()).getMPFMessageFromS3(any(MPFKafkaMessageInternal.class),
                any(MPFContextReqsCarrier.class), any(Timer.Sample.class));
        verify(mpfs3HelperImpl, atLeastOnce()).saveMPFMessageToS3(any(MessageInternal.class), any(Timer.Sample.class));*/


        verify(kafkaProducer, times(2)).rxInitTransactions();
        verify(kafkaProducer, times(2)).rxBeginTransaction();
        verify(kafkaProducer, times(2)).rxSend(any(KafkaProducerRecord.class));
        verify(kafkaProducer, never()).rxAbortTransaction();
        verify(kafkaProducer, times(1)).rxCommitTransaction();
    }

    private List<KafkaOutboundMessageWrapper> getOutgoingMessages() {
        List<KafkaOutboundMessageWrapper> retVal = new ArrayList<>();
        retVal.add(new KafkaOutboundMessageWrapper(TOPIC,
                Json.encode(createMockDeciderMPFKafkaMessageInternal(contextLogger)), ""));
        return retVal;
    }

    private KafkaConsumerRecords getMockKafkaConsumerRecords() {
        TopicPartition topicPartition = new TopicPartition(TOPIC, PARTITION);
        ConsumerRecord consumerRecord = new ConsumerRecord(TOPIC, PARTITION, 0L, KEY,
                Json.encode(createMockDeciderMPFKafkaMessageInternal(contextLogger)));
        List<ConsumerRecord> consumerRecordList = new ArrayList<>();
        consumerRecordList.add(consumerRecord);
        Map<TopicPartition, List<ConsumerRecord>> consumerRecordsMap = new HashMap<>();
        consumerRecordsMap.put(topicPartition, consumerRecordList);
        ConsumerRecords consumerRecords = new ConsumerRecords(consumerRecordsMap);
        io.vertx.kafka.client.consumer.KafkaConsumerRecords records = new KafkaConsumerRecordsImpl(consumerRecords);
        KafkaConsumerRecords kafkaConsumerRecords = new KafkaConsumerRecords(records);
        return kafkaConsumerRecords;
    }

    private KafkaConsumerRecord getMockKafkaConsumerRecord() {
        return getMockKafkaConsumerRecords().recordAt(0);
    }
}

