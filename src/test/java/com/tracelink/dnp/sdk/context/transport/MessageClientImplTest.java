/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.context.transport;

import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.Clients;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.MessageClient;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.MPFTestBaseHelper;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.HelloRequest;
import com.tracelink.dnp.sdk.mpf.message.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3HelperImpl;
import com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils;

import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;

import java.util.Map;
import java.util.concurrent.TimeUnit;

import org.apache.commons.lang3.NotImplementedException;
import org.apache.kafka.clients.producer.Producer;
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

import software.amazon.awssdk.awscore.exception.AwsServiceException;

import static com.tracelink.dnp.sdk.context.worldview.rx.S3ClientRxImplTest.AWS_SERVICE_EXCEPTION;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.DECIDER_MESSAGE_SERVICE;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.KAFKA_ERROR_THROWN;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockFactMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockHeadersInternalRequestHeaderV2;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.createMockDeciderMPFKafkaMessageInternal;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockDefaultConfigMap;
import static com.tracelink.dnp.sdk.mpf.utils.MPFBaseUtil.getMockRecordMetadata;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED;
import static org.junit.Assert.assertEquals;
import static org.junit.Assert.fail;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;
import static org.powermock.api.mockito.PowerMockito.doNothing;
import static org.powermock.api.mockito.PowerMockito.mockStatic;
import static org.powermock.api.mockito.PowerMockito.whenNew;

/**
 * Test class for MessageClientRxImpl.
 * <p>
 * Create 30JUN2020
 *
 * @author jlaske
 */
@RunWith(PowerMockRunner.class)
@PowerMockRunnerDelegate(BlockJUnit4ClassRunner.class)
@PowerMockIgnore({"javax.management.*", "javax.net.ssl.*", "javax.crypto.*", "javax.security.*",
        "javax.xml.*", "com.sun.org.apache.xerces.*", "javax.xml.*", "org.xml.*"})
@PrepareForTest({Context.class, Clients.class, MPFS3HelperImpl.class, MessageClientBase.class,
        ProducerRegistry.class, MPFConfigRetrieverRegistry.class, Producer.class, Object.class,
        MessageTimerUtils.class})
public class MessageClientImplTest extends MPFTestBaseHelper {

    private static ModuleContext moduleContext;
    private static ContextLogger contextLogger;
    private static MPFS3HelperImpl mpfs3HelperImpl;
    private static ProducerRegistry producerRegistry;
    private static KafkaProducer kafkaProducer;
    private static io.vertx.kafka.client.producer.KafkaProducer kafkaProducerDelegate;
    private static Producer producer;
    private static MessageClientImpl messageClient;
    private static MessageClientImpl spiedMessageClient;
    private static MPFConfigRetriever mpfConfigRetriever;
    private static Vertx vertx;


    @BeforeClass
    public static void before() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** Begin Test %s", MessageClientImplTest.class));
        System.out.println("**** Any warning and errors after this point are expected");
        System.out.println("*************************************************************");
    }

    @AfterClass
    public static void after() {
        System.out.println("*************************************************************");
        System.out.println(String.format("**** End Test %s", MessageClientImplTest.class));
        System.out.println("*************************************************************");
    }

    @Before
    public void beforeEach() throws Exception {
        init();

        JsonObject config = new JsonObject(getMockDefaultConfigMap());
        moduleContext = ModuleContext.fromConfig(config);
        contextLogger = mock(ContextLogger.class);
        doNothing().when(contextLogger).info(anyString(), any(Object.class));

        mpfs3HelperImpl = mock(MPFS3HelperImpl.class);
        Single<MPFKafkaMessageInternal> mpfKafkaMessageInternal = Single
                .just(createMockDeciderMPFKafkaMessageInternal());
        when(mpfs3HelperImpl.saveMPFMessageToS3(any(MessageInternal.class))).thenReturn(mpfKafkaMessageInternal);
        Single<MessageInternal> messageInternal = Single.just(createMockFactMessageInternal());
        when(mpfs3HelperImpl.getMPFMessageFromS3(any(MPFKafkaMessageInternal.class), any(MPFContextReqsCarrier.class)))
                .thenReturn(messageInternal);

        mockStatic(MPFS3HelperImpl.class);
        whenNew(MPFS3HelperImpl.class).withAnyArguments().thenReturn(mpfs3HelperImpl);

        producer = mock(Producer.class);
        doNothing().when(producer).sendOffsetsToTransaction(any(Map.class), anyString());

        kafkaProducerDelegate = mock(io.vertx.kafka.client.producer.KafkaProducer.class);
        when(kafkaProducerDelegate.unwrap()).thenReturn(producer);

        kafkaProducer = mock(KafkaProducer.class);
        when(kafkaProducer.rxBeginTransaction()).thenReturn(Completable.complete());
        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class))).thenReturn(Single.just(getMockRecordMetadata()));
        when(kafkaProducer.rxCommitTransaction()).thenReturn(Completable.complete());
        when(kafkaProducer.rxAbortTransaction()).thenReturn(Completable.complete());
        when(kafkaProducer.getDelegate()).thenReturn(kafkaProducerDelegate);

        producerRegistry = mock(ProducerRegistry.class);
        when(producerRegistry.getKafkaProducer()).thenReturn(Single.just(kafkaProducer));
        mockStatic(ProducerRegistry.class);
        when(ProducerRegistry.getInstance()).thenReturn(producerRegistry);

        vertx = mock(Vertx.class);
        messageClient = new MessageClientImpl(contextLogger,
                createMockHeadersInternalRequestHeaderV2(),
                moduleContext,
                vertx);
        spiedMessageClient = spy(messageClient);
    }

    @Test
    public void publishFactSuccessTest() {
        TLObject tlObject = new HelloRequest();
        try {
            spiedMessageClient.publishFact(MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject)
                    .orElseThrow(e -> {
                        System.out.println("publish fact error encountered: " + e);
                        return e;
                    });
            System.out.println("publish fact succeeded.");
        } catch (Throwable throwable) {
            fail();
        }
        verify(kafkaProducer, times(1)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3HelperImpl, times(1)).saveMPFMessageToS3(any(MessageInternal.class));
    }

    @Test
    public void startMessageProcessingSuccessTest() {
        Single<MessageInternal> messageInternal = Single.just(createMockDeciderMessageInternal());
        when(mpfs3HelperImpl.getMPFMessageFromS3(any(MPFKafkaMessageInternal.class), any(MPFContextReqsCarrier.class)))
                .thenReturn(messageInternal);
        TLObject tlObject = new HelloRequest();
        try {
            spiedMessageClient.startProcessing(MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, DECIDER_MESSAGE_SERVICE)
                    .orElseThrow(e -> {
                        System.out.println("start message processing error encountered: " + e);
                        return e;
                    });
            System.out.println("start message processing succeeded.");
        } catch (Throwable throwable) {
            fail();
        }

        verify(kafkaProducer, times(1)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3HelperImpl, times(1)).saveMPFMessageToS3(any(MessageInternal.class));
    }

    @Test
    public void submitMessageTimerSuccessTest() {
        TLObject tlObject = new HelloRequest();
        try {
            spiedMessageClient.submitMessageTimer("TimerName", MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, 5000)
                    .orElseThrow(e -> {
                        System.out.println("Message timer submission error encountered: " + e);
                        return e;
                    });
            System.out.println("Message timer submission succeeded.");
        } catch (Throwable throwable) {
            fail();
        }
        verify(kafkaProducer, times(1)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3HelperImpl, times(1)).saveMPFMessageToS3(any(MessageInternal.class));
    }

    @Test
    public void submitRecurringMessageTimerSuccessTest() {
        TLObject tlObject = new HelloRequest();
        try {
            spiedMessageClient.submitRecurringMessageTimer("TimerName", MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, 5000,
                    3, TimeUnit.DAYS)
                    .orElseThrow(e -> {
                        System.out.println("Message timer submission error encountered: " + e);
                        return e;
                    });
            System.out.println("Message timer submission succeeded.");
        } catch (Throwable throwable) {
            fail();
        }
        verify(kafkaProducer, times(1)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3HelperImpl, times(1)).saveMPFMessageToS3(any(MessageInternal.class));
    }

    @Test
    public void submitRecurringMessageTimerIntervalFailureTest() {
        TLObject tlObject = new HelloRequest();
        try {
            spiedMessageClient.submitRecurringMessageTimer("TimerName", MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, 5000,
                    0, TimeUnit.DAYS)
                    .orElseThrow(e -> {
                        System.out.println("Message timer submission error encountered: " + e);
                        return e;
                    });
            fail();
        } catch (IllegalArgumentException e) {
            assertEquals("Message Timer recur interval cannot be less than 1.", e.getMessage());
        } catch (Throwable throwable) {
            fail();
        }

        verify(kafkaProducer, times(0)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3HelperImpl, times(0)).saveMPFMessageToS3(any(MessageInternal.class));
    }

    @Test
    public void submitRecurringMessageTimerIntervalTypeFailureTest() {
        TLObject tlObject = new HelloRequest();
        try {
            spiedMessageClient.submitRecurringMessageTimer("TimerName", MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, 5000,
                    5, TimeUnit.HOURS)
                    .orElseThrow(e -> {
                        System.out.println("Message timer submission error encountered: " + e);
                        return e;
                    });
            fail();
        } catch (IllegalArgumentException e) {
            assertEquals("Message Timer recur interval type cannot be smaller than days.", e.getMessage());
        } catch (Throwable throwable) {
            fail();
        }

        verify(kafkaProducer, times(0)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3HelperImpl, times(0)).saveMPFMessageToS3(any(MessageInternal.class));
    }

    @Test
    public void publishFactS3FailureTest() {
        TLObject tlObject = new HelloRequest();
        when(mpfs3HelperImpl.saveMPFMessageToS3(any(MessageInternal.class)))
                .thenReturn(Single.error(() -> AwsServiceException.builder().message(AWS_SERVICE_EXCEPTION).build()));
        try {
            spiedMessageClient.publishFact(MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject)
                    .orElseThrow(e -> {
                        System.out.println("publish fact error encountered: " + e);
                        return e;
                    });
            System.out.println("publish fact succeeded.");
            fail();
        } catch (Throwable throwable) {
            assertEquals(AWS_SERVICE_EXCEPTION, throwable.getMessage());
        }

        verify(kafkaProducer, times(0)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3HelperImpl, times(1)).saveMPFMessageToS3(any(MessageInternal.class));
    }

    @Test
    public void publishFactKafkaFailureTest() {
        TLObject tlObject = new HelloRequest();
        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class))).thenReturn(
                Single.error(new RuntimeException(KAFKA_ERROR_THROWN)));
        try {
            spiedMessageClient.publishFact(MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject)
                    .orElseThrow(e -> {
                        System.out.println("publish fact error encountered: " + e);
                        return e;
                    });
            System.out.println("publish fact succeeded.");
            fail();
        } catch (Throwable throwable) {
            assertEquals(KAFKA_ERROR_THROWN, throwable.getMessage());
        }

        verify(kafkaProducer, times(1)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3HelperImpl, times(1)).saveMPFMessageToS3(any(MessageInternal.class));
    }

    @Test
    public void startMessageProcessingS3FailureTest() throws InterruptedException {
        TLObject tlObject = new HelloRequest();
        Single<MessageInternal> messageInternal = Single.just(createMockDeciderMessageInternal());
        when(mpfs3HelperImpl.getMPFMessageFromS3(any(MPFKafkaMessageInternal.class), any(MPFContextReqsCarrier.class)))
                .thenReturn(messageInternal);
        when(mpfs3HelperImpl.saveMPFMessageToS3(any(MessageInternal.class)))
                .thenReturn(Single.error(() -> AwsServiceException.builder().message(AWS_SERVICE_EXCEPTION).build()));

        try {
            spiedMessageClient.startProcessing(MPFBaseUtil.DECIDER_MESSAGE_TYPE, tlObject, DECIDER_MESSAGE_SERVICE)
                    .orElseThrow(e -> {
                        System.out.println("start message processing error encountered: " + e);
                        return e;
                    });
            System.out.println("start message processing succeeded.");
            fail();
        } catch (Throwable throwable) {
            assertEquals(AWS_SERVICE_EXCEPTION, throwable.getMessage());
        }

        verify(kafkaProducer, times(0)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3HelperImpl, times(1)).saveMPFMessageToS3(any(MessageInternal.class));
    }

    @Test
    public void startMessageProcessingKafkaTransactionFailureTest() throws InterruptedException {
        TLObject tlObject = new HelloRequest();
        when(kafkaProducer.rxSend(any(KafkaProducerRecord.class))).thenReturn(
                Single.error(new RuntimeException(KAFKA_ERROR_THROWN)));
        Single<MessageInternal> messageInternal = Single.just(createMockDeciderMessageInternal());
        when(mpfs3HelperImpl.getMPFMessageFromS3(any(MPFKafkaMessageInternal.class), any(MPFContextReqsCarrier.class)))
                .thenReturn(messageInternal);
        try {
            spiedMessageClient.startProcessing(MPFBaseUtil.DECIDER_MESSAGE_TYPE, tlObject, DECIDER_MESSAGE_SERVICE)
                    .orElseThrow(e -> {
                        System.out.println("start message processing error encountered: " + e);
                        return e;
                    });
            System.out.println("start message processing succeeded.");
            fail();
        } catch (Throwable throwable) {
            assertEquals(KAFKA_ERROR_THROWN, throwable.getMessage());
        }

        verify(kafkaProducer, times(1)).rxSend(any(KafkaProducerRecord.class));
        verify(mpfs3HelperImpl, times(1)).saveMPFMessageToS3(any(MessageInternal.class));
    }

    @Test
    public void multiRegionPublishFactSuccessTest() throws Throwable {
        TLObject tlObject = new HelloRequest();

        try {
            spiedMessageClient.publishFact(MPFBaseUtil.FACT_MESSAGE_TYPE, tlObject, "someEnvironment")
                    .orElseThrow(e -> {
                        System.out.println("multi region publish fact error encountered: " + e);
                        return e;
                    });
            System.out.println("multi region publish fact succeeded.");
            fail();
        } catch (NotImplementedException nie) {
            assertEquals(CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED, nie.getMessage());
        }
    }

    @Test
    public void multiRegionStartMessageProcessingSuccessTest() throws Throwable {
        TLObject tlObject = new HelloRequest();
        Single<MessageInternal> messageInternal = Single.just(createMockDeciderMessageInternal());
        when(mpfs3HelperImpl.getMPFMessageFromS3(any(MPFKafkaMessageInternal.class), any(MPFContextReqsCarrier.class)))
                .thenReturn(messageInternal);
        try {
            spiedMessageClient.startProcessing(MPFBaseUtil.DECIDER_MESSAGE_TYPE, tlObject, DECIDER_MESSAGE_SERVICE,
                    "someEnvironment")
                    .orElseThrow(e -> {
                        System.out.println("multi region start message processing error encountered: " + e);
                        return e;
                    });
            System.out.println("multi region start message processing succeeded.");
            fail();
        } catch (NotImplementedException nie) {
            assertEquals(CROSS_REGION_HAS_NOT_BEEN_IMPLEMENTED, nie.getMessage());
        }
    }
}

