/*
 *
 *  * Copyright (C) 2020. TraceLink Inc.
 *  * All rights reserved.
 *  * www.tracelink.com
 *
 */

package com.tracelink.dnp.sdk.context.transport;

import com.fasterxml.jackson.databind.JsonNode;
import com.tracelink.dnp.adminutils.FactGeneratorUtils;
import com.tracelink.dnp.adminutils.TimerFactHolder;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.datameshpipelinemanager.datameshfactv1.DatameshPipelineManagerDataMeshFactV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.transport.rx.MessageClientRxImpl;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.consume.MPFConsumer;
import com.tracelink.dnp.sdk.mpf.message.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.MessageInternal;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.DeciderMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3HelperImpl;
import com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.utils.factgen.DeltaCalculator;
import com.tracelink.wv.utils.factgen.FactGenerator;

import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import io.vertx.reactivex.kafka.client.producer.KafkaProducerRecord;
import org.apache.commons.io.FilenameUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.concurrent.atomic.AtomicLong;
import java.nio.charset.StandardCharsets;

/**
 * The class for MessageClientBase that has common methods for rx and non-rx message client
 */
public class MessageClientBase {
    protected final ContextLogger logger;
    protected final MPFConfigRetriever mpfConfigRetriever;
    protected final Single<KafkaProducer> kafkaProducer;
    protected final HeadersInternalRequestHeaderV2 header;
    protected final MPFS3Helper mpfs3Helper;
    protected final ModuleContext moduleContext;
    protected final Vertx vertx;
    private final Timer s3MetricTimer;
    private final Timer kafkaMetricTimer;
    private final DistributionSummary kafkaMetricRecordSize;
    private final DistributionSummary kafkaMetricThrottle;

    protected static String CANCEL_MESSAGE_TIMER_TYPE = "message-service-manager:cancel-message-timer:v1";
    protected static String MESSAGE_SERVICE_MANAGER_APP = "message-service-manager";
    // protected static long MAX_PAYLOAD_SIZE_KAFKA_STORAGE = 1;
    protected static long MAX_PAYLOAD_SIZE_KAFKA_STORAGE = 1048576;

    /**
     * The constructor for MessageClientBase
     *
     * @param logger        - logger
     * @param header        - internal header
     * @param moduleContext - the module context
     * @param vertx         - vertx instance
     */
    public MessageClientBase(ContextLogger logger, HeadersInternalRequestHeaderV2 header,
                             ModuleContext moduleContext, Vertx vertx) {
        this.logger = logger;
        this.mpfConfigRetriever = MPFConfigRetrieverRegistry.getInstance().getTlMpfConfigRetriever();
        this.header = header;
        this.kafkaProducer = ProducerRegistry.getInstance().getKafkaProducer();
        this.mpfs3Helper = new MPFS3HelperImpl(logger, moduleContext, vertx);
        this.moduleContext = moduleContext;
        this.vertx = vertx;


        //Metrics
        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        s3MetricTimer = metricRegistry.timer(MessageClientBase.class, "s3.request.latency");
        kafkaMetricTimer = metricRegistry.timer(MessageClientBase.class, "kafka.request.latency");
        kafkaMetricRecordSize = metricRegistry.summary(MessageClientBase.class, "kafka.request.size.bytes");
        kafkaMetricThrottle = metricRegistry.summary(MessageClientBase.class, "kafka.throttle.time");
    }

    /**
     * @param registerLogger the logger
     * @param moduleContext  the module context
     * @param vertx          the vertx
     */
    public static void registerUnsafeFactPublishingFunctionsForAdmin(ContextLogger registerLogger,
                                                                     ModuleContext moduleContext,
                                                                     Vertx vertx) {
        registerLogger.info("Setup Messaging Framework123");
        registerLogger.debug("Setup unsafe publishing lambdas");
        com.tracelink.dnp.adminutils.MessageClient.publishFactUnsafe = (header, messageType, payload) -> {
            var logger = Utils.createLogger(
                    header.getDataspace(),
                    header.getEventName(),
                    header.getContext().getOwnerId(),
                    MessageClientBase.class.getName(),
                    header.getLicensePlate(),
                    moduleContext
            );
            var client = new MessageClientRxImpl(logger, header, moduleContext, vertx, null);
            return client.publishFactBaseUnsafe(messageType, payload);
        };

        com.tracelink.dnp.adminutils.MessageClient.timerPublishFact = (timerFactHolder) ->
                ((MessageClientRxImpl)(timerFactHolder).getMessageClient())
                        .timerPublishFact(timerFactHolder);

        FactGeneratorUtils.publishDataMeshFactUnsafe = (header, factGeneratorObject, messageType) -> {
            var logger = Utils.createLogger(
                    header.getDataspace(),
                    header.getEventName(),
                    header.getContext().getOwnerId(),
                    MessageClientBase.class.getName(),
                    header.getLicensePlate(),
                    moduleContext
            );
            JsonNode deltaCalculator = DeltaCalculator.calculateDelta(
                    Json.IMPL.getMapper().readTree(factGeneratorObject.getOriginalPayload()),
                    Json.IMPL.getMapper().readTree(factGeneratorObject.getUpdatedPayload())
            );
            FactGenerator factGenerator = FactGenerator.builder(logger)
                    .withOnBehalfOfApplication(factGeneratorObject.getOnBehalfOfApplication())
                    .withObjectId(factGeneratorObject.getObjectId())
                    .withObjectSchemaName(factGeneratorObject.getBusinessObjectName())
                    .withObjectSchemaVersion(factGeneratorObject.getBusinessObjectVersion())
                    .withAction(FactGenerator.Action.valueOf(factGeneratorObject.getFactGeneratorAction()))
                    .withModifiedData(deltaCalculator.toString())
                    .withUpdatedData(factGeneratorObject.getUpdatedPayload())
                    .withReasonForChange(factGeneratorObject.getReasonForChange())
                    .build();
            DatameshPipelineManagerDataMeshFactV1 dataMeshFactMessage = factGenerator.generateDataMeshFactMessage();
            var dataMeshFactPayload = Json.encode(dataMeshFactMessage).get();
            var client = new MessageClientRxImpl(logger, header, moduleContext, vertx, null);
            return client.publishFactBaseUnsafe(messageType, dataMeshFactPayload);
        };
    }

    /**
     * The general method to publish Fact, which can be used by both rx and nonRx message client
     *
     * @param messageType - message type
     * @param payload     - payload
     * @return - Completable
     */
    protected Completable publishFactBase(String messageType, TLObject payload) {
        if (StringUtils.isEmpty(messageType) || payload == null) {
            throw new IllegalArgumentException("messageType or payload is empty");
        }
        // temporary time measurements
        AtomicLong totalTime = new AtomicLong(System.currentTimeMillis());
        AtomicLong preparationTime = new AtomicLong(System.currentTimeMillis());
        AtomicLong kafkaPublishTime = new AtomicLong(System.currentTimeMillis());
        AtomicLong s3PublishTime = new AtomicLong(System.currentTimeMillis());

        return NotificationMessageUtils.createFactMessageInternal(
                MessageUtils.createDNPMessageHeader(header), messageType, payload)
                .map(mi -> {
                    preparationTime.set(System.currentTimeMillis() - preparationTime.get());
                    return mi;
                })
                .flatMapCompletable(mi -> sendKafkaMessage(mi))
                .doOnComplete(() -> {
                    totalTime.set(System.currentTimeMillis() - totalTime.get());
                    logger.info("publishFact Time in ms"
                            + "[Total=" + totalTime
                            + ", Prep=" + preparationTime
                            + ", S3=" + s3PublishTime
                            + ", Kafka=" + kafkaPublishTime
                            + " ]");
                }
                );
    }

    /**
     * The general method to publish a Fact, which can be used by both rx and nonRx message client. This version accepts
     * an arbitrary string with no payload validation, and is only intended for use in special cases like the Opus
     * jumpbox. You should probably use the safe version instead.
     *
     * @param messageType - message type
     * @param payload     - payload
     * @return - Completable
     */
    protected Completable publishFactBaseUnsafe(String messageType, String payload) {
        if (StringUtils.isEmpty(messageType) || payload == null) {
            throw new IllegalArgumentException("messageType or payload is empty");
        }
        return NotificationMessageUtils.createFactMessageInternalUnsafe(
                MessageUtils.createDNPMessageHeader(header), messageType, payload)
                .flatMapCompletable(messageInternal -> sendKafkaMessage(messageInternal, false));
    }

    /**
     * The method to publish Fact via a timer payload.
     * Also sets the inherited timer values
     *
     * @param factHolder timerFactHolder with all params
     * @return - Completable
     */
    protected Completable timerPublishFactBase(TimerFactHolder factHolder) {
        if (StringUtils.isEmpty(factHolder.getMessageType()) || factHolder.getPayload() == null) {
            throw new IllegalArgumentException("messageType or payload is empty");
        }
        return NotificationMessageUtils.createFactMessageInternal(
                MessageUtils.createDNPTimerMessageHeader(header, factHolder),
                factHolder.getMessageType(), factHolder.getPayload())
                .flatMapCompletable(messageInternal -> sendKafkaMessage(messageInternal, false));
    }

    /**
     * The general method to start a message processing, which can be used by both rx and nonRx message client
     *
     * @param messageType    - message type
     * @param payload        - payload
     * @param messageService - message service
     * @return - Completable
     */
    protected Completable startProcessingBase(String messageType, TLObject payload, String messageService) {
        if (StringUtils.isEmpty(messageType) || StringUtils.isEmpty(messageService) || payload == null) {
            throw new IllegalArgumentException("messageType or payload is empty");
        }
        return DeciderMessageUtils.createStartMessageInternal(
                MessageUtils.createDNPMessageHeader(header), messageType, messageService, payload)
                .flatMapCompletable(this::sendKafkaMessage);
    }

    /**
     * The general method to submit a message timer, which can be used by both rx and nonRx message client
     *
     * @param timerName          Name of the timer being submitted
     * @param messageType        Message Type of payload
     * @param payload            Payload to publish
     * @param msUntilExecute     Time in milliseconds until the timer executes
     * @param timerRecurInterval For recurring messages, how long to wait after an execute to execute the message again
     * @return Completable will indicate successful publishing of message or error
     */
    protected Completable submitMessageTimerBase(String timerName, String messageType, TLObject payload,
                                                 long msUntilExecute, long timerRecurInterval) {
        return MessageTimerUtils
                .createTimerMessageInternal(header, timerName, messageType, payload, msUntilExecute, timerRecurInterval)
                 .flatMapCompletable(this::sendKafkaMessage);
    }

    /**
     * Submits the message to Kafka and S3
     * Will always validate the message payload
     *
     * @param messageInternal Message to submit
     * @return Completable for success of submitting the message
     */
    private Completable sendKafkaMessage(MessageInternal messageInternal) {
        return sendKafkaMessage(messageInternal, true);
    }

    /**
     * Submits the message to Kafka and S3
     *
     * @param messageInternal Message to submit
     * @param validatePayload Flag for validating the payload
     * @return Completable for success of submitting the message
     */
    private Completable sendKafkaMessage(MessageInternal messageInternal, boolean validatePayload) {
        String topicName = FilenameUtils.removeExtension(messageInternal
                .getMpfHeaderInternal()
                .getPayloadSchemaName());

        return (validatePayload
                ? JsonSchemaManager.getInstance(moduleContext)
                        .validateJson(vertx,
                                moduleContext.getAppName(),
                                messageInternal.getPayload(),
                                topicName,
                                logger)
                : Completable.complete())
                .andThen(saveMessageToS3(messageInternal)
                        .map(mpfKafkaMessageInternal -> {
                            kafkaMetricThrottle
                                    .record(MessageUtils.getTimeNow() - mpfKafkaMessageInternal.getMpfHeaderInternal()
                                            .getPublishTime());
                            if (messageInternal.getPayload().length() < this.MAX_PAYLOAD_SIZE_KAFKA_STORAGE) {
                                mpfKafkaMessageInternal.setPayload(messageInternal.getPayload());
                                mpfKafkaMessageInternal.setMpfContextInternal(messageInternal.getMpfContextInternal());
                                logger.info("Storing message payload in kafka object Id:"
                                        + mpfKafkaMessageInternal.getS3ObjectId());
                            } else {
                                logger.info("Not Storing message payload in kafka object Id:"
                                        + mpfKafkaMessageInternal.getS3ObjectId());
                            }
                            return mpfKafkaMessageInternal;
                        })
                        .flatMap(MessageUtils::getKafkaProducerRecord)
                        .zipWith(kafkaProducer, (record, producer) -> Pair.of(producer, record))
                        .flatMap(producerRecordPair -> {
                            KafkaProducer producer = producerRecordPair.getLeft();
                            KafkaProducerRecord record = producerRecordPair.getRight();
                            kafkaMetricRecordSize
                                    .record(record.value().toString().getBytes(StandardCharsets.UTF_8).length);
                            Timer.Sample sample = Timer.start();
                            return producer.rxSend(record).doOnEvent((ign, ex) -> sample.stop(kafkaMetricTimer));
                        }))
                .ignoreElement();
    }

    /**
     * Submits the message to Kafka and S3
     * Will always validate the message payload
     *
     * @param messageInternal Message to submit
     * @return Completable for success of submitting the message
     */
    private Completable sendKafkaMessageWithTimer(MessageInternal messageInternal,
                                                  AtomicLong kafkaTime,
                                                  AtomicLong s3Time) {
        return sendKafkaMessageWithTimer(messageInternal, true, kafkaTime, s3Time);
    }

    /**
     * Submits the message to Kafka and S3
     *
     * @param messageInternal Message to submit
     * @param validatePayload Flag for validating the payload
     * @return Completable for success of submitting the message
     */
    private Completable sendKafkaMessageWithTimer(MessageInternal messageInternal, boolean validatePayload,
                                         AtomicLong kafkaTime,
                                         AtomicLong s3Time) {
        String topicName = FilenameUtils.removeExtension(messageInternal
                .getMpfHeaderInternal()
                .getPayloadSchemaName());

        AtomicLong s3StartTime = new AtomicLong(System.currentTimeMillis());
        AtomicLong kafkaStartTime = new AtomicLong();
        return (validatePayload
                ? JsonSchemaManager.getInstance(moduleContext)
                .validateJson(vertx,
                        moduleContext.getAppName(),
                        messageInternal.getPayload(),
                        topicName,
                        logger)
                : Completable.complete())
                .andThen(mpfs3Helper.saveMPFMessageToS3(messageInternal)
                        .flatMap(mpfMessageInternal -> {
                            s3Time.set(System.currentTimeMillis() - s3StartTime.get());
                            kafkaStartTime.set(System.currentTimeMillis());
                            if (messageInternal.getPayload().length() < this.MAX_PAYLOAD_SIZE_KAFKA_STORAGE) {
                                mpfMessageInternal.setPayload(messageInternal.getPayload());
                                mpfMessageInternal.setMpfContextInternal(messageInternal.getMpfContextInternal());
                                logger.info("Storing message payload in kafka object Id:"
                                        + mpfMessageInternal.getS3ObjectId());
                            } else {
                                logger.info("Not Storing message payload in kafka object Id:"
                                        + mpfMessageInternal.getS3ObjectId());
                            }
                            return MessageUtils.getKafkaProducerRecord(mpfMessageInternal);
                        })
                        .zipWith(kafkaProducer, (record, producer) -> Pair.of(producer, record))
                        .flatMap(producerRecordPair -> {
                            KafkaProducer producer = producerRecordPair.getLeft();
                            KafkaProducerRecord record = producerRecordPair.getRight();
                            return producer.rxSend(record)
                                    .map(x -> {
                                        kafkaTime.set(System.currentTimeMillis() - kafkaStartTime.get());
                                        return x;
                                    });
                        }))
                .ignoreElement();
    }

    private Single<MPFKafkaMessageInternal> saveMessageToS3(MessageInternal messageInternal) {
        Timer.Sample sample = Timer.start();
        return mpfs3Helper.saveMPFMessageToS3(messageInternal)
                .doOnEvent((ign, ex) -> sample.stop(s3MetricTimer));
    }
}
