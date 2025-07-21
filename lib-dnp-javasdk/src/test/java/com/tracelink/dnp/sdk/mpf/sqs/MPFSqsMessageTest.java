/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.sqs;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.testutils.UnitTestUtils;
import com.tracelink.dnp.utils.parser.Json;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordsImpl;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecords;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.record.TimestampType;
import org.junit.AfterClass;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.junit.runners.BlockJUnit4ClassRunner;
import org.powermock.core.classloader.annotations.PowerMockIgnore;
import org.powermock.core.classloader.annotations.PrepareForTest;
import org.powermock.modules.junit4.PowerMockRunner;
import org.powermock.modules.junit4.PowerMockRunnerDelegate;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.pojos.networkadministration.queryserviceassociatessolutionv1.Predicate.LogicalOperator.TRUE;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.INITIAL_DELAY_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.MESSAGE_ID_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.QUEUE_URL_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.RECEIPT_HANDLE_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.RECEIVE_COUNT_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.S3_EXCEPTION_ENCOUNTERED_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.SQS_PROCESSING_EXCEPTION_ENCOUNTERED_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.SQS_THROTTLING_ERROR_ENCOUNTERED_HEADER;
import static com.tracelink.dnp.sdk.mpf.kafka.OffsetTracker.PRE_COMMIT_HOOK_S3_RATE_LIMIT_HEADER;
import static com.tracelink.dnp.sdk.mpf.parallelconsumer.workqueues.SizeBasedWorkQueueManager.MPF_TOTAL_MESSAGE_SIZE_HEADER;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.PARTITION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.TOPIC;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessage;
import static org.junit.Assert.assertEquals;

/**
 * Test class for MPFSqsMessage.
 * <p>
 * Create 25JAN2024
 *
 * @author Jackson Powell
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.xml.*", "com.sun.org.apache.xerces.*", "org.xml.*"})
@PrepareForTest({})
public class MPFSqsMessageTest extends MPFTestBaseHelper {
    private ContextLogger logger;

    @BeforeClass
    public static void before() throws Exception {
        System.out.println("*************************************************************");
        System.out.println("**** Begin Test " + MPFSqsMessageTest.class);
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println("**** End Test " + MPFSqsMessageTest.class);
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() {
        init();
        logger = UnitTestUtils.createUnitTestLogger(MPFSqsMessageTest.class);
    }

    @Test
    public void testConvertKafkaRecordToSqsMessage() {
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
        String messageSize = "12412";
        mockKafkaConsumerRecord.getDelegate().record().headers().add(MPF_TOTAL_MESSAGE_SIZE_HEADER,
                messageSize.getBytes());
        mockKafkaConsumerRecord.getDelegate().record().headers().add(MESSAGE_ID_HEADER,
                "messageId".getBytes());
        mockKafkaConsumerRecord.getDelegate().record().headers().add(RECEIVE_COUNT_HEADER,
                "3".getBytes());
        mockKafkaConsumerRecord.getDelegate().record().headers().add(RECEIPT_HANDLE_HEADER,
                "receiptHandle".getBytes());
        mockKafkaConsumerRecord.getDelegate().record().headers().add(QUEUE_URL_HEADER,
                "queueUrl".getBytes());
        mockKafkaConsumerRecord.getDelegate().record().headers().add(INITIAL_DELAY_HEADER,
                "10".getBytes());
        mockKafkaConsumerRecord.getDelegate().record().headers().add(SQS_PROCESSING_EXCEPTION_ENCOUNTERED_HEADER,
                TRUE.toString().getBytes());
        mockKafkaConsumerRecord.getDelegate().record().headers().add(SQS_THROTTLING_ERROR_ENCOUNTERED_HEADER,
                TRUE.toString().getBytes());
        mockKafkaConsumerRecord.getDelegate().record().headers().add(S3_EXCEPTION_ENCOUNTERED_HEADER,
                TRUE.toString().getBytes());
        mockKafkaConsumerRecord.getDelegate().record().headers().add(PRE_COMMIT_HOOK_S3_RATE_LIMIT_HEADER,
                TRUE.toString().getBytes());

        MPFSqsMessage mpfSqsMessage = new MPFSqsMessage(mockKafkaConsumerRecord);
        assertEquals(offset, mpfSqsMessage.getOffset());
        assertEquals(TOPIC, mpfSqsMessage.getTopic());
        assertEquals(PARTITION, mpfSqsMessage.getPartition());
        assertEquals(timestamp, mpfSqsMessage.getTimestamp());
        assertEquals(timestampType, mpfSqsMessage.getTimestampType());
        assertEquals(KEY, mpfSqsMessage.getKey());
        assertEquals(encodedMessage, mpfSqsMessage.getValue());
        assertEquals(Map.of(MPF_TOTAL_MESSAGE_SIZE_HEADER, messageSize), mpfSqsMessage.getHeaders());
    }

    @Test
    public void testSerializeMpfSqsMessage() {
        String messageSize = "12412";
        MPFSqsMessage message = new MPFSqsMessage()
                .withKey(KEY)
                .withOffset(20)
                .withTopic(TOPIC)
                .withPartition(PARTITION)
                .withTimestamp(MessageUtils.getTimeNow())
                .withTimestampType(TimestampType.LOG_APPEND_TIME)
                .withHeaders(Map.of(MPF_TOTAL_MESSAGE_SIZE_HEADER, messageSize))
                .withValue(Json.encode(createMockDeciderMessage(logger)).get());
        MPFSqsMessage messageAfterSerialization = Json.decodeValue(Json.encode(message).get(), MPFSqsMessage.class).get();
        assertEquals(message.getOffset(), messageAfterSerialization.getOffset());
        assertEquals(message.getTopic(), messageAfterSerialization.getTopic());
        assertEquals(message.getPartition(), messageAfterSerialization.getPartition());
        assertEquals(message.getKey(), messageAfterSerialization.getKey());
        assertEquals(message.getValue(), messageAfterSerialization.getValue());
        assertEquals(message.getTimestamp(), messageAfterSerialization.getTimestamp());
        assertEquals(message.getTimestampType(), messageAfterSerialization.getTimestampType());
        assertEquals(message.getHeaders(), messageAfterSerialization.getHeaders());
    }
}
