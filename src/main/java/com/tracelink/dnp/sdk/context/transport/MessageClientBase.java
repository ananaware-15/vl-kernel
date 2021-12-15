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
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetypesresponsev2.MessageType;
import com.tracelink.dnp.pojos.datameshpipelinemanager.datameshfactv1.DatameshPipelineManagerDataMeshFactV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.transport.rx.MessageClientRxImpl;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapterV2Impl;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageContext;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageStackEntry;
import com.tracelink.dnp.sdk.mpf.message.v2.s3details.MessageS3Detail;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.mpf.utils.DeciderMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.common.util.Guid;
import com.tracelink.wv.utils.factgen.DeltaCalculator;
import com.tracelink.wv.utils.factgen.FactGenerator;

import io.reactivex.schedulers.Schedulers;

import org.apache.commons.io.FilenameUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Optional;

import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

/**
 * The class for MessageClientBase that has common methods for rx and non-rx message client
 */
@SuppressWarnings("unchecked")
public class MessageClientBase {
    protected final ContextLogger logger;
    protected final HeadersInternalRequestHeaderV2 header;
    protected final MPFS3Helper mpfs3Helper;
    protected final ModuleContext moduleContext;
    protected final Vertx vertx;
    private final Timer kafkaMetricTimer;
    private final DistributionSummary kafkaMetricRecordSize;
    private final DistributionSummary kafkaMetricThrottle;
    private MPFContextReqsCarrier contextReqs;

    protected static String CANCEL_MESSAGE_TIMER_TYPE = "message-service-manager:cancel-message-timer:v1";
    protected static String MESSAGE_SERVICE_MANAGER_APP = "message-service-manager";

    /**
     * The constructor for MessageClientBase
     *
     * @param logger        - logger
     * @param header        - internal header
     * @param moduleContext - the module context
     * @param vertx         - vertx instance
     * @param contextReqs   - context reqs
     */
    public MessageClientBase(ContextLogger logger, HeadersInternalRequestHeaderV2 header,
                             ModuleContext moduleContext, Vertx vertx, MPFContextReqsCarrier contextReqs) {
        this.logger = logger;
        this.header = header;
        this.mpfs3Helper = new MPFS3Helper(logger, moduleContext, vertx);
        this.moduleContext = moduleContext;
        this.vertx = vertx;
        this.contextReqs = contextReqs;

        //Metrics
        DefaultMetricRegistry metricRegistry = DefaultMetricRegistry.instance(moduleContext);
        kafkaMetricTimer = metricRegistry.timer(MessageClientBase.class, "kafka.request.latency");
        kafkaMetricRecordSize = metricRegistry.summary(MessageClientBase.class, "kafka.request.size.bytes");
        kafkaMetricThrottle = metricRegistry.summary(MessageClientBase.class, "kafka.throttle.time");
    }

    /**
     * @param registerLogger the logger
     * @param moduleContext  the module context
     * @param vertx          the vertx
     * @param contextReqs    context reqs
     */
    public static void registerUnsafeFactPublishingFunctionsForAdmin(ContextLogger registerLogger,
                                                                     ModuleContext moduleContext,
                                                                     Vertx vertx, MPFContextReqsCarrier contextReqs) {
        registerLogger.info("Setup Messaging Framework");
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
            var client = new MessageClientRxImpl(logger, header, moduleContext, vertx, null, contextReqs);
            return client.publishFactBaseUnsafe(messageType, payload);
        };

        com.tracelink.dnp.adminutils.MessageClient.timerPublishFact = (timerFactHolder) ->
                ((MessageClientRxImpl) (timerFactHolder).getMessageClient())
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
            var client = new MessageClientRxImpl(logger, header, moduleContext, vertx, null, contextReqs);
            return client.publishFactBaseUnsafe(messageType, dataMeshFactPayload);
        };
    }

    /**
     * The general method to publish Fact, which can be used by both rx and nonRx message client
     * For message types with no MessageClass (V1) it generates a V1 message
     * For message types with a FACT MessageClass (V2) it generates a V2 message
     *
     * @param messageType - message type
     * @param payload     - payload
     * @return - Completable
     */
    protected Completable publishFactBase(String messageType, TLObject payload) {
        return validateFact(messageType, payload)
                .flatMapCompletable(redisMessageType -> redisMessageType.getMessageClass() == null
                        ? NotificationMessageUtils.createFactMessageInternal(logger,
                                MessageUtils.createDNPMessageHeader(header), messageType, payload, Optional.empty())
                        .flatMapCompletable(this::sendKafkaMessage)
                        : createFactMessage(logger, messageType, payload, Optional.empty())
                        .flatMapCompletable(this::sendKafkaMessage)
                );
    }

    /**
     * Validate Fact message
     *
     * @param messageType    - message type
     * @param payload        - payload
     * @return Completable
     */
    public static Single<MessageType> validateFact(String messageType, TLObject payload) {
        if (StringUtils.isEmpty(messageType) || payload == null) {
            throw new IllegalArgumentException("messageType or payload is empty");
        }

        return MPFConfigRetriever.getInstance().getConfigForMessageType(messageType)
                .flatMap(existingMessageType -> (null != existingMessageType.getMessageClass()
                        && MPFMessageClass.valueOf(existingMessageType.getMessageClass().name())
                        != MPFMessageClass.FACT)
                        ? Single.error(new MPFBadRequestException("Invalid messageType for publishFact endpoint."))
                        : Single.just(existingMessageType));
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
        return NotificationMessageUtils.createFactMessageInternal(logger,
                        MessageUtils.createDNPTimerMessageHeader(header, factHolder),
                        factHolder.getMessageType(), factHolder.getPayload(), Optional.empty())
                .flatMapCompletable(messageInternal -> sendKafkaMessage(messageInternal, false));
    }

    /**
     * The general method to start a message processing, which can be used by both rx and nonRx message client
     *
     * @param messageType    - message type
     * @param messageService - message service
     * @param payload        - payload
     * @return - Completable
     */
    protected Completable sendRequestBase(String messageType, String messageService, TLObject payload) {
        return validateRequest(messageType, messageService, payload)
                .andThen(createRequestMessage(logger, messageType, messageService, payload, Optional.empty()))
                .flatMapCompletable(this::sendKafkaMessage);
    }

    /**
     * Validate Request message
     *
     * @param messageType    - message type
     * @param messageService - destination message service
     * @param payload        - payload
     * @return Completable
     */
    public static Completable validateRequest(String messageType, String messageService, TLObject payload) {
        if (StringUtils.isEmpty(messageType) || StringUtils.isEmpty(messageService) || payload == null) {
            throw new IllegalArgumentException("messageType, messageService, or payload is empty");
        }

        MPFConfigRetriever mpfConfigRetriever = MPFConfigRetriever.getInstance();
        return mpfConfigRetriever.getConfigForMessageType(messageType)
                .flatMap(existingMessageType ->
                        (null != existingMessageType.getMessageClass() && !MPFMessageClass.valueOf(
                                existingMessageType.getMessageClass().name()).isRequest)
                                    ? Single.error(
                                    new MPFBadRequestException("Invalid messageType for sendRequest endpoint."))
                                    : mpfConfigRetriever.getConfigForMessageService(messageService)
                ).flatMapCompletable(existingMessageService -> {
                    String messageServiceType = existingMessageService.getMessageServiceType();
                    if (!MessageUtils.DECIDER_MESSAGE_SERVICE_TYPE.equalsIgnoreCase(messageServiceType)) {
                        return Completable.error(new MPFBadRequestException(
                                String.format("Message service '%s' to send request is not valid, "
                                + "should be decider or activity message service", messageServiceType)));
                    } else {
                        return Completable.complete();
                    }
                });
    }

    /**
     * The method to create a Message instance for send request message
     *
     * @param logger          - contextLogger to log errors
     * @param messageType     - message type
     * @param messageService  - message service
     * @param payload         - payload
     * @param translateClient - translateClient
     * @return Message object for sending an MPF request
     */
    public Single<Message> createRequestMessage(ContextLogger logger, String messageType, String messageService,
                                                TLObject payload, Optional<TranslateClient> translateClient) {
        return MessageUtils.getMessageType(messageType)
                .map(redisMessageType -> {
                            String guid = Guid.type1();
                            String messageProcessingId = generateMessageProcessingId(messageService, guid);
                            long timeNow = MessageUtils.getTimeNow();

                            List<MessageStackEntry> stack = new ArrayList<>();
                            stack.add(new MessageStackEntry()
                                            .withMessageId(guid)
                                            .withMessageType(messageType)
                                            .withMessageService(messageService)
                                            .withMessagePublishedTime(timeNow)
                                            .withOriginatingApplication(header.getContext().getAppName())
                                    //.withOriginatingTLRegion("region") TODO update for cross-region functionality
                            );

                            return (Message) createNewMessage(messageProcessingId, stack)
                                    //All BaseMessageDetail setters below this line
                                    .withMessageId(guid)
                                    .withMessageType(messageType)
                                    .withMessageService(messageService)
                                    .withStepName(null)
                                    .withMessagePublishedTime(timeNow)
                                    .withPaused(false)
                                    //.withDestinationTLRegion(null) //TODO update for cross-region functionality
                                    //.withOriginatingTLRegion(null) //TODO update for cross-region functionality
                                    .withContextVariables(new HashMap<>())
                                    .withMessageClass(redisMessageType.getMessageClass())
                                    .withPayloadSchemaName(redisMessageType.getPayloadSchemaName())
                                    //.withPayloadFile(null) //TODO Update for large payload handling
                                    .withPayload(
                                            MessageUtils.getPayload(logger, payload, "sendRequest", translateClient));
                        }
                );
    }

    /**
     * The method to create a Message instance for publish fact message
     *
     * @param logger          - contextLogger to log errors
     * @param messageType     - message type
     * @param payload         - payload
     * @param translateClient - translateClient
     * @return Message object for sending an MPF request
     */
    public Single<Message> createFactMessage(ContextLogger logger, String messageType, TLObject payload,
                                             Optional<TranslateClient> translateClient) {
        return MessageUtils.getMessageType(messageType)
                .map(redisMessageType -> {
                            String guid = Guid.type1();
                            String messageProcessingId = generateMessageProcessingId(messageType, guid);
                            long timeNow = MessageUtils.getTimeNow();

                            List<MessageStackEntry> stack = new ArrayList<>();
                            stack.add(new MessageStackEntry()
                                            .withMessageId(guid)
                                            .withMessageType(messageType)
                                            .withMessageService(null)
                                            .withMessagePublishedTime(timeNow)
                                            .withOriginatingApplication(header.getContext().getAppName())
                                    //.withOriginatingTLRegion("region") TODO update for cross-region functionality
                            );

                            return (Message) createNewMessage(messageProcessingId, stack)
                                    //All BaseMessageDetail setters below this line
                                    .withMessageId(guid)
                                    .withMessageType(messageType)
                                    .withMessageService(null)
                                    .withStepName(null)
                                    .withMessagePublishedTime(timeNow)
                                    .withPaused(false)
                                    //.withDestinationTLRegion(null) //TODO update for cross-region functionality
                                    //.withOriginatingTLRegion(null) //TODO update for cross-region functionality
                                    .withContextVariables(new HashMap<>())
                                    .withMessageClass(redisMessageType.getMessageClass())
                                    .withPayloadSchemaName(redisMessageType.getPayloadSchemaName())
                                    //.withPayloadFile(null) //TODO Update for large payload handling
                                    .withPayload(
                                            MessageUtils.getPayload(logger, payload, "sendRequest", translateClient));
                        }
                );
    }

    /**
     * Create a new Message with minimum values
     *
     * @param messageProcessingId MessageProcessingId for the new message
     * @param stack               Stack for the new message
     * @return The new Message
     */
    private Message createNewMessage(String messageProcessingId, List<MessageStackEntry> stack) {
        return new Message()
                .withSchemaVersion("2")
                .withMessageProcessingId(messageProcessingId)
                .withStack(stack)
                //.withMessageFlow(null) //TODO Replace this once MessageFlow is implemented
                .withContext(new MessageContext().withHeaders(header))
                .withS3Details(new MessageS3Detail()
                        .withSubscribingApps(new ArrayList<>())
                        .withChildList(new ArrayList<>())
                        .withHistory(new ArrayList<>())
                );
    }

    /**
     * Generate the ID for the message
     *
     * @param messageTypeOrService Message type or service of the message
     * @param guid           Randomly generated GUID for the message
     * @return Full message processing ID
     */
    private static String generateMessageProcessingId(String messageTypeOrService, String guid) {
        return String.format("%s-%s-%s", messageTypeOrService, "PROCESS", guid);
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
        return DeciderMessageUtils.createStartMessageInternal(logger,
                        MessageUtils.createDNPMessageHeader(header), messageType, messageService, payload,
                        Optional.empty())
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

    @Deprecated
    private Single<MPFKafkaMessageInternal> saveMessageToS3(MessageInternal messageInternal) {
        Timer.Sample sample = Timer.start();
        return mpfs3Helper.saveMPFMessageToS3(messageInternal, sample, contextReqs, header);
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
    @Deprecated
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
                            return mpfKafkaMessageInternal;
                        })
                        .flatMap(MessageUtils::getKafkaProducerRecord)
                        .flatMap(record -> {
                            kafkaMetricRecordSize
                                    .record(record.value().toString().getBytes(StandardCharsets.UTF_8).length);
                            Timer.Sample sample = Timer.start();
                            return ProducerRegistry.getInstance().getKafkaProducer()
                                    .flatMap(producer -> producer.rxSend(record)
                                            .doOnEvent((ign, ex) -> sample.stop(kafkaMetricTimer)));
                        }))
                .observeOn(Schedulers.io())
                .ignoreElement();
    }

    /**
     * Submits the message to Kafka and S3
     * Will always validate the message payload
     *
     * @param message Message to submit
     * @return Completable for success of submitting the message
     */
    private Completable sendKafkaMessage(Message message) {
        return sendKafkaMessage(message, true);
    }

    /**
     * Submits the message to Kafka and S3
     *
     * @param message         Message to submit
     * @param validatePayload Flag for validating the payload
     * @return Completable for success of submitting the message
     */
    private Completable sendKafkaMessage(Message message, boolean validatePayload) {
        return (validatePayload
                ? JsonSchemaManager.getInstance(moduleContext)
                .validateJson(vertx,
                        moduleContext.getAppName(),
                        message.getPayload(),
                        FilenameUtils.removeExtension(message.getPayloadSchemaName()),
                        logger)
                : Completable.complete())
                .andThen(MessageAdapterV2Impl.createUploadMessageAdapter(mpfs3Helper, moduleContext, contextReqs,
                        logger))
                .flatMap(adapter -> adapter.uploadMessageToS3(message)
                        .map(uploadPair -> Pair.of(adapter, uploadPair)))
                .doOnSuccess(ign -> kafkaMetricThrottle.record(
                        MessageUtils.getTimeNow() - message.getMessagePublishedTime()))
                .flatMap(uploadPair -> uploadPair.getKey().createKafkaMessage(
                        uploadPair.getValue().getKey(),
                        uploadPair.getValue().getValue(),
                        null))
                .flatMap(record -> MPFKafkaProducer.getInstance().publishKafkaMessageNonTransactional(record))
                .observeOn(Schedulers.io())
                .ignoreElement();
    }
}
