/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.context.transport;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.reflect.TypeToken;
import com.google.gson.Gson;
import com.tracelink.dnp.adminutils.FactGeneratorUtils;
import com.tracelink.dnp.adminutils.TimerFactHolder;
import com.tracelink.dnp.adminutils.TimerRequestHolder;
import com.tracelink.dnp.adminutils.mpf.AdminMessageOptions;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageRequestDetail;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.messages.MPFVersion;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.pojos.datameshpipelinemanager.datameshfactv1.DatameshPipelineManagerDataMeshFactV1;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.headers.HeadersImpl;
import com.tracelink.dnp.sdk.context.transport.rx.MessageClientRxImpl;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapterV2Impl;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer;
import com.tracelink.dnp.sdk.mpf.message.v1.MPFKafkaMessageInternal;
import com.tracelink.dnp.sdk.mpf.message.v1.MessageInternal;
import com.tracelink.dnp.sdk.mpf.utils.DeciderMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.EventClientHolder;
import com.tracelink.dnp.sdk.mpf.utils.MPFPayloadScanner;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.utils.factgen.DeltaCalculator;
import com.tracelink.wv.utils.factgen.FactGenerator;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.io.FilenameUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.function.Supplier;

import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.KAFKA_STORAGE_PAYLOAD_SIZE_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.MULTIREGION_PROCESSOR_MESSAGE_COUNT;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.createOutboundPayloadWithEncodedMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.createOutboundPayloadWithMessageFile;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.isForwardingOutboundMessage;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_CLASS_MISSING;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_TYPE_OR_PAYLOAD_IS_EMPTY;

/**
 * The class for MessageClientBase that has common methods for rx and non-rx message client
 */
@SuppressWarnings("unchecked")
public class MessageClientBase {
    public static final String APP_CONFIGURED_FOR_V2 = "App is configured for MPF V2"
            + " but is attempting to publish a V1 message";
    protected final ContextLogger logger;
    protected final HeadersInternalRequestHeaderV2 header;
    protected final MPFS3Helper mpfs3Helper;
    protected final ModuleContext moduleContext;
    protected final Vertx vertx;
    private TLContext context;
    private final Timer kafkaMetricTimer;
    private final DistributionSummary kafkaMetricRecordSize;
    private final DistributionSummary kafkaMetricThrottle;
    private final MPFContextReqsCarrier contextReqs;
    private MetricRegistry metricRegistry;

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
        metricRegistry = ModuleCollection.getItem(moduleContext, MetricRegistry.class);
        kafkaMetricTimer = metricRegistry.timer("kafka.request.latency");
        kafkaMetricRecordSize = metricRegistry.summary("kafka.request.size.bytes");
        kafkaMetricThrottle = metricRegistry.summary("kafka.throttle.time");
    }

    protected MessageClientBase(MessageClientBase client, HeadersImpl headers, ContextLogger logger) {
        this.logger = logger;
        this.header = headers.getRequestHeader();
        this.mpfs3Helper = new MPFS3Helper(logger, client.moduleContext, client.vertx);
        this.moduleContext = client.moduleContext;
        this.vertx = client.vertx;
        this.contextReqs = client.contextReqs;
        this.kafkaMetricTimer = client.kafkaMetricTimer;
        this.kafkaMetricRecordSize = client.kafkaMetricRecordSize;
        this.kafkaMetricThrottle = client.kafkaMetricThrottle;
    }

    /**
     * Initialize message client with reference to context.
     *
     * @param context TLContext
     */
    public void initialize(TLContext context) {
        this.context = context;
    }

    /**
     * @param registerLogger the logger
     * @param moduleContext  the module context
     * @param vertx          the vertx
     * @param contextReqs    context reqs
     */
    public static void registerUnsafeFactPublishingFunctionsForAdmin(ContextLogger registerLogger,
                                                                     ModuleContext moduleContext,
                                                                     Vertx vertx,
                                                                     Supplier<MPFContextReqsCarrier> contextReqs) {
        registerLogger.info("Setup Messaging Framework");
        registerLogger.debug("Setup unsafe publishing lambdas");
        com.tracelink.dnp.adminutils.MessageClient.publishFactUnsafe = (header, messageType, payload) -> {
            var logger = Utils.createLogger(header, MessageClientBase.class, moduleContext);
            var client = new MessageClientRxImpl(logger, header, moduleContext, vertx, null, contextReqs.get());
            return client.publishFactBaseUnsafe(messageType, payload);
        };

        com.tracelink.dnp.adminutils.MessageClient.timerPublishFact = (timerFactHolder) ->
                ((MessageClientRxImpl) (timerFactHolder).getMessageClient())
                        .timerPublishFact(timerFactHolder);

        com.tracelink.dnp.adminutils.MessageClient.timerPublishRequest = (timerRequestHolder) ->
                ((MessageClientRxImpl) (timerRequestHolder).getMessageClient())
                        .timerPublishRequest(timerRequestHolder);

        FactGeneratorUtils.publishDataMeshFactUnsafe = (header, factGeneratorObject, messageType) -> {
            var logger = Utils.createLogger(header, MessageClientBase.class, moduleContext);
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
            //ToDo : Transition to DatameshPipelineManagerDataMeshFactV2
            // and set isAudited once lib-admin-utils changes are done
            DatameshPipelineManagerDataMeshFactV1 dataMeshFactMessage = factGenerator.generateDataMeshFactMessage();
            var client = new MessageClientRxImpl(logger, header, moduleContext, vertx, null, contextReqs.get());
            return client.publishFactBaseUnsafe(messageType, Json.encode(dataMeshFactMessage).get());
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
        return NotificationMessageUtils.validateFact(messageType, payload)
                .flatMapCompletable(redisMessageType -> {
                            Completable response;
                            if (redisMessageType.getMessageClass() == null) {
                                response = isMpfV2()
                                        ? Completable.error(new IllegalArgumentException(APP_CONFIGURED_FOR_V2))
                                        : NotificationMessageUtils.createFactMessageInternal(logger,
                                                MessageUtils.createDNPMessageHeader(header), messageType, payload,
                                                Optional.empty())
                                        .flatMapCompletable(this::sendKafkaMessage);
                            } else {
                                response = NotificationMessageUtils.createFactMessage(logger, messageType,
                                                payload, header, Optional.empty(), false)
                                        .flatMapCompletable(this::sendKafkaMessage);
                            }
                            return response;
                        }
                );
    }

    /**
     * Only for use with MPF V2.
     * The general method to publish Fact, which can be used by both rx and nonRx message client
     *
     * @param messageType    - message type
     * @param payload        - payload
     * @param messageOptions - Message config options
     * @return - Completable
     */
    protected Completable publishFactBase(String messageType, TLObject payload, MessageOptions messageOptions) {
        return validateAndCreateFactMessage(messageType, payload, messageOptions)
                .flatMapCompletable(this::sendKafkaMessage);
    }

    /**
     * Only for use with MPF V2 using the admin client to publish Fact with admin message options.
     * Will not validate the payload
     *
     * @param messageType     - message type
     * @param payload         - payload
     * @param messageOptions  - admin message options
     * @param eventClientRx   - event client for large payload support
     * @return - Completable
     */
    public Completable publishFactAdminBase(String messageType, TLObject payload, AdminMessageOptions messageOptions,
                                            EventClientRx eventClientRx) {
        return Completable.defer(() -> NotificationMessageUtils.validateFact(messageType, payload)
                .flatMapCompletable(redisMessageType -> Objects.isNull(redisMessageType.getMessageClass())
                        ? Completable.error(new IllegalArgumentException(
                                String.format(MESSAGE_CLASS_MISSING, messageType)))
                        : Completable.complete()))
                .andThen(Completable.defer(() -> Json.encode(payload).toSingle()
                        .flatMapCompletable(encodedPayload -> publishFactBaseUnsafe(messageType, encodedPayload,
                                new EventClientHolder(eventClientRx), messageOptions))));
    }

    /**
     * Create a fact message after validating the message type, message class, and payload
     *
     * @param messageType    message type of fact to create
     * @param payload        payload of fact to create
     * @param messageOptions message options of fact to create
     * @return Fact message with the given message type, payload, and message options.
     */
    private Single<Message> validateAndCreateFactMessage(String messageType, TLObject payload,
                                                         MessageOptions messageOptions) {
        return NotificationMessageUtils.validateFact(messageType, payload)
                .flatMap(redisMessageType -> {
                    if (redisMessageType.getMessageClass() == null) {
                        return Single.error(
                                new IllegalArgumentException(String.format(MESSAGE_CLASS_MISSING, messageType)));
                    } else {
                        return NotificationMessageUtils.createFactMessage(logger, messageType, payload,
                                        header, Optional.empty(), messageOptions, false);
                    }
                });
    }


    /**
     * Create outboundMessage payload with encodedMessage or MessageFile depending on the size of the message
     *
     * @param message    message to send outbound
     * @param s3ClientRx Worldview s3 client
     * @return Outbound message payload with appS3Message or presignedS3MessageFile.
     */
    private Single<ForwardingOutboundMpfMessageV1> createPayloadWithEncodedMessageOrMessageFile(Message message,
                                                                                                S3ClientRx s3ClientRx) {
        // TODO TL-1282: Move kafkaStoragePayloadSize from app config to deployment config
        return Json.encode(message)
                .toSingle()
                .flatMap(msg -> msg.length() < MapUtils.getInteger(moduleContext.getConfigMap(),
                        KAFKA_STORAGE_PAYLOAD_SIZE_KEY, MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)
                        ? Single.just(createOutboundPayloadWithEncodedMessage(msg, message.getDestinationTLRegion()))
                        : saveMultiRegionMessageToS3Transfer(message, s3ClientRx)
                        .map(fullS3Key ->
                                createOutboundPayloadWithMessageFile(fullS3Key, message.getDestinationTLRegion())));
    }

    /**
     * Indicate whether flag is set to MPF V2 or not.
     *
     * @return true if configured for v2, else false
     */
    private boolean isMpfV2() {
        return getMpfVersion() == MPFVersion.V2;
    }

    /**
     * Return the configured MPFVersion
     *
     * @return Configured MPF Version
     */
    public MPFVersion getMpfVersion() {
        return MPFVersion.V2;
    }

    /**
     * Method used to publish fact from external message client to avoid schema validation.
     * This fact will not have large payload support, meaning no URLs will be replaced.
     *
     * @param messageType - message type
     * @param payload     - payload
     * @return - Completable
     */
    public Completable publishFactBaseUnsafe(String messageType, String payload) {
        return publishFactBaseUnsafe(messageType, payload, new EventClientHolder(), new MessageOptions());
    }

    /**
     * Method used to publish fact from external message client with large payload support to avoid schema validation.
     *
     * @param messageType - message type
     * @param payload     - payload
     * @param eventClient - Rx event client
     * @return - Completable
     */
    public Completable publishFactBaseUnsafe(String messageType, String payload, EventClientRx eventClient) {
        return publishFactBaseUnsafe(messageType, payload, new EventClientHolder(eventClient), new MessageOptions());
    }

    /**
     * The general method to publish a Fact, which can be used by both rx and nonRx message client. This version accepts
     * an arbitrary string with no payload validation, and is only intended for use in special cases like the Opus
     * jumpbox. You should probably use the safe version instead.
     *
     * @param messageType    - message type
     * @param payload        - payload
     * @param holder         - Object holding event client
     * @param messageOptions - message options
     * @return - Completable
     */
    private Completable publishFactBaseUnsafe(String messageType, String payload, EventClientHolder holder,
                                              MessageOptions messageOptions) {
        return Single.defer(() -> {
            if (StringUtils.isBlank(payload)) {
                return Single.error(new IllegalArgumentException(MESSAGE_TYPE_OR_PAYLOAD_IS_EMPTY));
            }
            return TLJsonObject.tlFromJson(payload).toSingle();
        })
        .flatMapCompletable(payloadObject -> NotificationMessageUtils.validateFact(messageType, payloadObject)
                .flatMapCompletable(redisMessageType -> redisMessageType.getMessageClass() == null
                        ? NotificationMessageUtils.createFactMessageInternalUnsafe(
                                MessageUtils.createDNPMessageHeader(header), messageType, payload)
                        .flatMapCompletable(messageInternal -> sendKafkaMessage(messageInternal, false))
                        : NotificationMessageUtils.createFactMessage(logger, messageType, payloadObject, header,
                                Optional.empty(), messageOptions, false)
                        .flatMapCompletable(messageInternalV2 -> sendKafkaMessage(messageInternalV2, false, true, false,
                                holder))));
    }

    /**
     * Send a request, bypassing schema validation.
     * This request will not have large payload support, meaning no URLs will be replaced.
     *
     * @param messageType    - Message type
     * @param messageService - Message service
     * @param payload        - Payload
     * @return Completable
     */
    public Completable sendRequestUnsafe(String messageType, String messageService, TLObject payload) {
        return sendRequestBase(messageType, messageService, payload, false, new EventClientHolder());
    }

    /**
     * Send a request, bypassing schema validation.
     * This request will not have large payload support, meaning no URLs will be replaced.
     *
     * @param messageType    - Message type
     * @param messageService - Message service
     * @param payload        - Payload
     * @param messageOptions - Message options
     * @return Completable
     */
    public Completable sendRequestUnsafe(String messageType,
                                         String messageService,
                                         TLObject payload,
                                         MessageOptions messageOptions) {
        return sendRequestBase(messageType, messageService, payload, messageOptions, false, new EventClientHolder());
    }

    /**
     * Send a request with large payload support, bypassing schema validation.
     *
     * @param messageType    - Message type
     * @param messageService - Message service
     * @param payload        - Payload
     * @param messageOptions - Message options
     * @param eventClient    - Rx Event Client
     * @return Completable
     */
    public Completable sendRequestUnsafe(String messageType,
                                         String messageService,
                                         TLObject payload,
                                         MessageOptions messageOptions,
                                         EventClientRx eventClient) {
        return sendRequestBase(messageType, messageService, payload, messageOptions, false,
                new EventClientHolder(eventClient));
    }

    /**
     * Send a message object, bypassing schema validation.
     *
     * @param message Message object to send
     * @return Completable
     */
    public Completable sendMessageUnsafe(Message message) {
        return MessageUtils.validateMessage(message)
                .andThen(Completable.defer(() -> sendKafkaMessage(message, false, true, true,
                        new EventClientHolder())))
                .doOnError(err -> logger.error("Failed to send message", err));
    }

    /**
     * Send a message object with large payload support, bypassing schema validation.
     *
     * @param message     Message object to send
     * @param eventClient Rx event client
     * @return Completable
     */
    public Completable sendMessageUnsafe(Message message, EventClientRx eventClient) {
        return MessageUtils.validateMessage(message)
                .andThen(Completable.defer(() -> sendKafkaMessage(message, false, true, true,
                        new EventClientHolder(eventClient))))
                .doOnError(err -> logger.error("Failed to send message", err));
    }

    /**
     * The method to publish Fact via a timer payload.
     * Also sets the inherited timer values
     *
     * @param factHolder timerFactHolder with all params
     * @return - Completable
     */
    protected Completable timerPublishFactBase(TimerFactHolder factHolder) {
        return NotificationMessageUtils.validateFact(factHolder.getMessageType(), factHolder.getPayload())
                .flatMapCompletable(redisMessageType -> redisMessageType.getMessageClass() == null
                        ? NotificationMessageUtils.createFactMessageInternal(logger,
                                MessageUtils.createDNPTimerMessageHeader(header, factHolder),
                                factHolder.getMessageType(), factHolder.getPayload(), Optional.empty())
                        .flatMapCompletable(messageInternal -> sendKafkaMessage(messageInternal, false))
                        : NotificationMessageUtils.createFactMessage(logger, factHolder.getMessageType(),
                                factHolder.getPayload(),
                                MessageUtils.createTimerMessageInternalRequestHeader(header, factHolder),
                                Optional.empty(),
                                // TODO TL-3727 Add partitionGroupConfiguration for timer published fact
                                new AdminMessageOptions()
                                        .withDestinationRegion(factHolder.getDestinationRegion()), false)
                        .flatMapCompletable(messageInternalV2 -> sendKafkaMessage(messageInternalV2, false, true,
                                false, new EventClientHolder(context))));
    }

    /**
     * The method to publish Request via a timer payload.
     * Also sets the inherited timer values
     *
     * @param requestHolder timerRequestHolder with all params
     * @return - Completable
     */
    protected Completable timerPublishRequestBase(TimerRequestHolder requestHolder) {
        return Single.fromCallable(() -> {
            if (StringUtils.isEmpty(requestHolder.getMessageType()) || requestHolder.getPayload() == null) {
                throw new IllegalArgumentException("messageType or payload is empty");
            }
            if (StringUtils.isEmpty(requestHolder.getMessageService())) {
                throw new IllegalArgumentException("messageService is empty");
            }
            return new Gson().fromJson(requestHolder.getStack(),
                    new TypeToken<ArrayList<MessageStackEntry>>() {}.getType());
        })
        .flatMap(listFromGson ->
                MessageTimerUtils.updateStackForTimerRequest((List<MessageStackEntry>) listFromGson))
        .flatMapCompletable(listFromGson -> RequestMessageUtils.validateRequest(requestHolder.getMessageType(),
                        requestHolder.getMessageService(), requestHolder.getPayload())
                .andThen(Single.defer(() -> RequestMessageUtils.createRequestFromTimer(logger,
                        requestHolder.getMessageType(),
                        requestHolder.getMessageService(), requestHolder.getPayload(), header,
                        Optional.empty(), (List<MessageStackEntry>) listFromGson, requestHolder,
                                requestHolder.getMessageFlowState())))
                .flatMap(message -> mpfs3Helper.getS3Client(contextReqs, message)
                        .flatMap(s3Client -> updateMessagePayloadForUploadIfNeeded(message, s3Client, mpfs3Helper,
                                        new EventClientHolder(context))
                                        .flatMap(updatedMessage -> isForwardingOutboundMessage(updatedMessage)
                                                ? Single.just(updatedMessage)
                                                : createOutboundMessageIfNeeded(updatedMessage, s3Client, false)
                                                .flatMap(outboundMessage -> RequestMessageUtils
                                                        .updateChildListForRequestMessage(logger, message,
                                                                mpfs3Helper, s3Client, outboundMessage))))
                        .onErrorReturn(err -> {
                            logger.warn("Failed to update child list for parent of message with id "
                                    + message.getMessageProcessingId(), err);
                            return message;
                        }))
                .flatMapCompletable(message -> sendKafkaMessage(message, false, false, false,
                        new EventClientHolder())));
    }

    /**
     * Unpauses a message flow with an updated payload.
     *
     * @param payload               Updated object information
     * @param messageProcessingId   MessageProcessingID from original MPF Message that was paused
     * @param originalPublishedDate yyyyMMdd for paused message
     * @param ownerId               OwnerID from paused message
     * @return Completable if successful
     */
    protected Completable unpauseMessageFlowBase(
            TLObject payload, String messageProcessingId, String originalPublishedDate, String ownerId) {
        return RequestMessageUtils.validateUnpauseRequestFields(
                payload, messageProcessingId, originalPublishedDate, ownerId)
                .andThen(Completable.defer(() -> Json.encode(payload).toSingle()
                        .flatMapCompletable(json -> sendUpdatedMessageFlowForUnpause(json, messageProcessingId,
                                originalPublishedDate, ownerId, new EventClientHolder(context)))));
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
        return sendRequestBase(messageType, messageService, payload, true, new EventClientHolder(context));
    }

    /**
     * The general method to start a message processing, which can be used by both rx and nonRx message client
     *
     * @param messageType     - message type
     * @param messageService  - message service
     * @param payload         - payload
     * @param validatePayload - Whether to validate the payload against the message type schema
     * @param holder          - Object holding optional EventClients (Rx vs Non-Rx)
     * @return Completable
     */
    protected Completable sendRequestBase(String messageType,
                                          String messageService,
                                          TLObject payload,
                                          boolean validatePayload,
                                          EventClientHolder holder) {
        return RequestMessageUtils.validateRequest(messageType, messageService, payload)
                .andThen(Single.defer(() -> RequestMessageUtils.createRequestMessage(logger, messageType,
                        messageService, payload, header, Optional.empty())))
                .flatMapCompletable(msg -> sendKafkaMessage(msg, validatePayload, true, false, holder));
    }

    /**
     * The general method to start a message processing with a specified retrial configuration, which can be used by
     * both rx and nonRx message client.
     *
     * @param messageType    - message type
     * @param messageService - message service
     * @param payload        - payload
     * @param messageOptions - MessageOptions
     * @return - Completable
     */
    protected Completable sendRequestBase(String messageType,
                                          String messageService,
                                          TLObject payload,
                                          MessageOptions messageOptions) {
        return sendRequestBase(messageType, messageService, payload, messageOptions, true,
                new EventClientHolder(context));
    }

    /**
     * The general method to start a message processing with a specified retrial configuration, which can be used by
     * both rx and nonRx message client.
     *
     * @param messageType     - message type
     * @param messageService  - message service
     * @param payload         - payload
     * @param messageOptions  - MessageOptions
     * @param validatePayload - Whether to validate the payload against the message type schema
     * @param holder          - Object holding optional EventClients (Rx vs Non-Rx)
     * @return - Completable
     */
    protected Completable sendRequestBase(String messageType,
                                          String messageService,
                                          TLObject payload,
                                          MessageOptions messageOptions,
                                          boolean validatePayload,
                                          EventClientHolder holder) {
        return RequestMessageUtils.validateRequest(messageType, messageService, payload)
                .andThen(Single.defer(() -> RequestMessageUtils.createRequestMessage(logger, messageType,
                        messageService, payload, header, Optional.empty(), messageOptions)))
                .flatMapCompletable(msg -> sendKafkaMessage(msg, validatePayload, true, false,
                        holder));
    }

    /**
     * The general method to start a message processing with specified admin message options, which can be used by
     * both rx and nonRx message client. Will not validate the message payload.
     *
     * @param messageType    - message type
     * @param messageService - message service
     * @param payload        - payload
     * @param messageOptions - MessageOptions
     * @param eventClientRx - Object holding event client for large payload support
     * @return - Completable
     */
    public Completable sendRequestAdminBase(String messageType,
                                            String messageService,
                                            TLObject payload,
                                            AdminMessageOptions messageOptions,
                                            EventClientRx eventClientRx) {
        return sendRequestBase(messageType, messageService, payload, messageOptions, false,
                new EventClientHolder(eventClientRx));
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
        return Completable.fromCallable(() -> {
            if (isMpfV2()) {
                throw new IllegalArgumentException(APP_CONFIGURED_FOR_V2);
            }
            if (StringUtils.isEmpty(messageType) || StringUtils.isEmpty(messageService) || payload == null) {
                throw new IllegalArgumentException("messageType or payload is empty");
            }
            return Completable.complete();
        }).andThen(Completable.defer(() -> DeciderMessageUtils.createStartMessageInternal(logger,
                        MessageUtils.createDNPMessageHeader(header), messageType, messageService, payload,
                        Optional.empty())
                .flatMapCompletable(this::sendKafkaMessage)));
    }

    /**
     * The general method to submit a message timer, which can be used by both rx and nonRx message client
     *
     * @param timerName          Name of the timer being submitted
     * @param messageType        Message Type of payload
     * @param payload            Payload to publish
     * @param msUntilExecute     Time in milliseconds until the timer executes
     * @param timerRecurInterval For recurring messages, how long to wait after an execute to execute the message again
     * @param intervalType       TimeUnit of interval
     * @param messageOptions     Object containing message configuration options
     * @return Completable will indicate successful publishing of message or error
     */
    protected Completable submitMessageTimerBase(String timerName, String messageType, TLObject payload,
                                                 long msUntilExecute, long timerRecurInterval, TimeUnit intervalType,
                                                 MessageOptions messageOptions) {
        return MessageTimerUtils
                .createTimerMessage(header, timerName, messageType, payload, msUntilExecute, timerRecurInterval,
                        intervalType, messageOptions, logger)
                .flatMapCompletable(this::sendKafkaMessage)
                .doOnError(err -> logger.error("Failed to submit message timer", err));
    }

    /**
     * Base method for submitting a recurring timer.
     *
     * @param timerName          Name of the timer being submitted
     * @param messageType        Message Type of payload
     * @param payload            Payload to publish
     * @param msUntilExecute     Time in milliseconds until the timer executes
     * @param interval           Interval between timer fires
     * @param intervalType       TimeUnit of interval
     * @param messageOptions     Message config options
     * @return Completable
     */
    protected Completable submitRecurringTimerBase(String timerName, String messageType, TLObject payload,
                                                   long msUntilExecute, int interval, TimeUnit intervalType,
                                                   MessageOptions messageOptions) {
        List<TimeUnit> intervalTypeList = Arrays.asList(TimeUnit.DAYS, TimeUnit.MINUTES, TimeUnit.HOURS);
        if (!intervalTypeList.contains(intervalType)) {
            return Completable.error(new IllegalArgumentException(
                    "Message Timer recur interval type only supports days, hours and minutes."));
        } else if (interval < 1) {
            return Completable.error(new IllegalArgumentException(
                    "Message Timer recur interval cannot be less than 1."));
        }
        return submitMessageTimerBase(timerName, messageType, payload, msUntilExecute, interval, intervalType,
                messageOptions);
    }

    /**
     * Resend the message at the given S3 message key after it ended up in the DLQ.
     *
     * @param s3MessageKey the full S3 message key.
     * @return Completable
     */
    public Completable sendUpdatedMessageForReplay(String s3MessageKey) {
        return mpfs3Helper.getS3Client(contextReqs, header)
                .flatMapCompletable(s3client ->
                        mpfs3Helper.getAndDecodeS3File(s3MessageKey, s3client, logger)
                                .flatMap(messageToReplay -> createMessageForReplay(messageToReplay, s3client))
                                .flatMapCompletable(outboundMessage -> sendMessageUnsafe(outboundMessage))
                );
    }

    /**
     * Create an message for replaying the original (failed) message.  For facts, basically a clone of the original
     * message is sent.  For error responses, the information from the original request which triggered the error is set
     * on the new message.
     *
     * @param messageToReplay the message which needs to be massaged.
     * @param s3client        the s3 client to use
     * @return the newly created outbound message which can be used to replay the original failed message.
     */
    private Single<Message> createMessageForReplay(Message messageToReplay, S3ClientRx s3client) {
        // Clone the original.
        Message message = messageToReplay.clone();

        // Massage the message if needed.
        MessageRequestDetail requestDetail = messageToReplay.getS3Details().getRequestDetails();
        if (requestDetail != null) {
            // messageToReplay is a response and not just a notification or fact.

            // copy the nested values from the original reuest back to the top level.
            message.setMessageType(requestDetail.getRequestMessageType());
            message.setMessageService(requestDetail.getRequestMessageService());
            message.setPayloadSchemaName(requestDetail.getRequestPayloadSchemaName());
            message.setPayload(requestDetail.getRequestPayload());
            message.setMessageClass(requestDetail.getRequestMessageClass());
            message.setPartitionGroupConfiguration(requestDetail.getRequestPartitionGroupConfiguration());
            message.setContext(requestDetail.getRequestMessageContext());

            // nullify the nested object.
            message.getS3Details().withRequestDetails(null);

            // the originating and destination region should be flipped.
            message.setDestinationTLRegion(messageToReplay.getOriginatingTLRegion());
            message.setOriginatingTLRegion(messageToReplay.getDestinationTLRegion());
        }

        // track the replayed message in its parents child list.
        return updateParentMessageForReplay(message, s3client);
    }

    /**
     * If replayMessage has no parent in its stack, just immediately returns replayMessage. Otherwise, it does the
     * following:
     *
     * <ol>
     *     <li>Update the context variables on replayMessage's parent.</li>
     *     <li>Wrap replayMessage in an outbound message if this is a cross-region situation.</li>
     *     <li>Call {@link RequestMessageUtils#updateChildListForRequestMessage(ContextLogger,
     *     Message, MPFS3Helper, S3ClientRx, Message)}
     *     to add replayMessage to its parent's child list.</li>
     * </ol>
     *
     * @param replayMessage the message being replayed
     * @param s3Client      the s3 client to use
     * @return the original replayMessage, or a new version of it wrapped in an outbound wrapper.
     */
    private Single<Message> updateParentMessageForReplay(Message replayMessage, S3ClientRx s3Client) {
        if (replayMessage.getStack().isEmpty()) {
            return Single.just(replayMessage);
        }
        MessageStackEntry parentMessageStackEntry = replayMessage.getStack().get(
                replayMessage.getStack().size() - 1);
        return mpfs3Helper.getAndDecodeS3File(parentMessageStackEntry, s3Client, logger)
                .flatMap(parentMessage -> {
                    // Update context variables on the parent based on history.
                    if (parentMessage.getS3Details().getHistory() != null) {
                        parentMessage.getS3Details().getHistory().stream().filter(historyEntry ->
                                        historyEntry.getMessageProcessingId().equals(
                                                replayMessage.getMessageProcessingId()))
                                .findFirst()
                                .map(historyEntry -> historyEntry.getResponse().getContextVariables())
                                .ifPresent(parentMessage::setContextVariables);

                        // Update the saved parent in S3.
                        return mpfs3Helper.saveMPFMessageToS3(parentMessage, true, s3Client)
                                .map(ign -> {
                                    // Update the replayMessage stack to point at the new version of the parent.
                                    parentMessageStackEntry.setS3VersionId(parentMessage.getS3VersionId());

                                    // Return the original message.
                                    return replayMessage;
                                });
                    } else {
                        // No history.  Just return the original message.
                        return Single.just(replayMessage);
                    }
                }).onErrorReturn(err -> {
                    logger.warn("Failed to update context variables of parent message {}",
                            parentMessageStackEntry.getS3MessageKey());
                    return replayMessage;
                })
                .flatMap(message -> createOutboundMessageIfNeeded(message, s3Client, true))
                .flatMap(outboundMessage -> RequestMessageUtils.updateChildListForRequestMessage(logger,
                                replayMessage, mpfs3Helper, s3Client, outboundMessage)
                        .onErrorReturn(err -> {
                            logger.warn("Failed to update child list for parent of message with key "
                                    + replayMessage.getS3MessageKey(), err);
                            return outboundMessage;
                        }));
    }

    @Deprecated
    private Single<MPFKafkaMessageInternal> saveMessageToS3(MessageInternal messageInternal) {
        Timer.Sample sample = Timer.start();
        return mpfs3Helper.saveMPFMessageToS3(messageInternal, sample, contextReqs);
    }

    /**
     * Saves the given multi region message to S3 to the static bucket of the originating region.
     *
     * @param message       Multi-region message to save to S3.
     *
     * @return Completable
     */
    private Completable saveMultiRegionMessageToS3(Message message, S3ClientRx s3ClientRx) {
        Counter multiRegionMessageCounter = metricRegistry.counter(MULTIREGION_PROCESSOR_MESSAGE_COUNT);
        multiRegionMessageCounter.increment();
        return mpfs3Helper.saveMPFMessageToS3(message, false, s3ClientRx)
                .ignoreElement();
    }

    /**
     * Saves the given multi region message to S3 to the transfer bucket of the originating region.
     *
     * @param message    Multi-region message to save to S3.
     * @param s3ClientRx Worldview s3 client
     * @return Full S3 message key that references the message in the transfer bucket.
     */
    private Single<String> saveMultiRegionMessageToS3Transfer(Message message, S3ClientRx s3ClientRx) {
        return mpfs3Helper.saveMPFMessageToS3Transfer(message, false, s3ClientRx);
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
     * Submits the message to Kafka and S3. V1 implementation.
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
                        .flatMap(record -> MPFKafkaProducer.getInstance()
                                .publishRecord(record, kafkaMetricRecordSize, kafkaMetricTimer)))
                .observeOn(Schedulers.io())
                .ignoreElement();
    }

    /**
     * Submits the message to Kafka and S3
     * Will always validate and update the message payload
     *
     * @param message Message to submit
     * @return Completable for success of submitting the message
     */
    private Completable sendKafkaMessage(Message message) {
        return sendKafkaMessage(message, true, true, false, new EventClientHolder(context));
    }

    /**
     * Submits the message to Kafka and S3. V2 implementation.
     *
     * @param message                       Message to submit
     * @param validatePayload               Flag for validating the payload
     * @param updatePayloadForPresignedUrls Flag for updating payload presignedUrl fields
     * @param wasMessagePreCreated          Flag for whether message was created before invoking the message client
     * @param holder                        Object holding event client for large payload support
     * @return Completable for success of submitting the message
     */
    private Completable sendKafkaMessage(
            Message message, boolean validatePayload, boolean updatePayloadForPresignedUrls,
            boolean wasMessagePreCreated, EventClientHolder holder) {
        return mpfs3Helper.getS3Client(contextReqs, message)
                .flatMapCompletable(client ->
                        sendKafkaMessage(message, validatePayload, updatePayloadForPresignedUrls, wasMessagePreCreated,
                                holder, client));
    }

    /**
     * Submits the message to Kafka and S3. V2 implementation.
     *
     * @param message                       Message to submit
     * @param validatePayload               Flag for validating the payload
     * @param updatePayloadForPresignedUrls Flag for updating payload presignedUrl fields
     * @param wasMessagePreCreated          Flag for whether message was created before invoking the message client
     * @param holder                        Object holding event client for large payload support
     * @param s3Client                      S3 Client
     * @return Completable for success of submitting the message
     */
    private Completable sendKafkaMessage(Message message, boolean validatePayload,
                                         boolean updatePayloadForPresignedUrls, boolean wasMessagePreCreated,
                                         EventClientHolder holder, S3ClientRx s3Client) {
        return (validatePayload ? validateMessagePayload(message) : Completable.complete())
                .andThen(Single.defer(() -> MessageAdapterV2Impl.createUploadMessageAdapter(mpfs3Helper, moduleContext,
                                contextReqs, logger))
                        .flatMap(adapter -> (updatePayloadForPresignedUrls
                                ? updateMessagePayloadForUploadIfNeeded(message, s3Client, mpfs3Helper, holder)
                                : Single.just(message))
                                .flatMap(updatedMessage -> createOutboundMessageIfNeeded(updatedMessage, s3Client,
                                        wasMessagePreCreated))
                                .flatMap(updatedMessage -> adapter
                                        .uploadMessageToS3(updatedMessage, s3Client, mpfs3Helper, wasMessagePreCreated)
                                        .map(uploadPair -> Pair.of(adapter, uploadPair)))))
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

    /**
     * Unpauses a message flow.
     *
     * @param payload               Updated payload info for unpause
     * @param messageProcessingId   MessageProcessingID from original MPF Message that was paused
     * @param originalPublishedDate yyyyMMdd for paused message
     * @param ownerId               OwnerID from paused message
     * @param holder                Object holding event client for large payload support
     * @return Completable if successful
     */
    private Completable sendUpdatedMessageFlowForUnpause(String payload, String messageProcessingId,
                                                         String originalPublishedDate, String ownerId,
                                                         EventClientHolder holder) {
        return Single.fromCallable(() -> MPFS3Helper
                .generateKeyForS3ClientRx(messageProcessingId, ownerId, originalPublishedDate))
                .flatMapCompletable(s3KeyRelative -> mpfs3Helper.getS3Client(contextReqs, header)
                        .flatMapCompletable(client -> client.getUnmodeledObjectAsBytes(S3TypeEnum.STATIC, s3KeyRelative)
                                .onErrorResumeNext(Maybe.defer(() -> client.getUnmodeledObjectAsBytes(S3TypeEnum.STATIC,
                                        MPFS3Helper.generateLegacyKeyForS3ClientRx(messageProcessingId,
                                                ownerId, originalPublishedDate))))
                                .switchIfEmpty(Single.error(new BadRequestException(
                                        "Message being unpaused does not exist for " + s3KeyRelative + " or legacy key "
                                                + MPFS3Helper.generateLegacyKeyForS3ClientRx(messageProcessingId,
                                                ownerId, originalPublishedDate))))
                                .flatMap(bytes -> {
                                    String responseString = new String(bytes);
                                    logger.debug(() -> "Response string from s3: "
                                            + MessageUtils.censorAuthZToken(responseString));
                                    return Json.decodeValueRelaxed(responseString, Message.class).toSingle();
                                })
                                .flatMapCompletable(pausedMessageFlow -> {
                                    if (Objects.isNull(pausedMessageFlow.getMessageFlow())) {
                                        return Completable.error(new BadRequestException(
                                                "Message being unpaused is not a message flow: "
                                                        + pausedMessageFlow.getS3MessageKey()));
                                    } else if (!pausedMessageFlow.getMessageFlow().isPaused()) {
                                        return Completable.error(new BadRequestException(
                                                "Message flow being unpaused is not in a paused state: "
                                                        + pausedMessageFlow.getS3MessageKey()));
                                    }
                                    pausedMessageFlow.setPayload(payload);
                                    return sendKafkaMessage(pausedMessageFlow, true, true, true, holder, client);
                                })));
    }

    /**
     * Validate the payload of the given message
     *
     * @param message Message with payload to validate
     * @return Completable after validation
     */
    private Completable validateMessagePayload(Message message) {
        return JsonSchemaManager.getInstance(moduleContext)
                .validateJson(vertx,
                        moduleContext.getAppName(),
                        message.getPayload(),
                        FilenameUtils.removeExtension(message.getPayloadSchemaName()),
                        logger);
    }

    /**
     * Update any non-null presigned url fields for a message payload being uploaded from the message client.
     *
     * @param message     Message to update
     * @param clientRx    Worldview S3 client
     * @param mpfS3Helper MPF S3 Helper
     * @param holder      Object holding optional Event Clients
     * @return Single of updated message.
     */
    private Single<Message> updateMessagePayloadForUploadIfNeeded(Message message, S3ClientRx clientRx,
                                                                  MPFS3Helper mpfS3Helper, EventClientHolder holder) {
        return Single.fromCallable(() -> !holder.clientExists())
                .flatMap(skipUrlReplacement -> {
                    if (skipUrlReplacement) {
                        logger.warn("No event client provided. No pre-signed URL fields will "
                                + "be replaced");
                        return Single.just(message);
                    } else {
                        return updateMessagePayloadForUpload(message, clientRx, mpfS3Helper, holder);
                    }
                });
    }

    /**
     * Retrieve pre-signed URL fields and update payload.
     *
     * @param message       Message
     * @param clientRx      S3ClientRx
     * @param mpfS3Helper   MPFS3Helper
     * @param holder        Event Client Holder Class
     * @return Single of updated Message
     */
    private Single<Message> updateMessagePayloadForUpload(Message message, S3ClientRx clientRx,
                                                          MPFS3Helper mpfS3Helper, EventClientHolder holder) {
        return MessageUtils.getPayloadToUpdateForOutgoingMessage(message)
                .flatMap(payloadToUpdate -> MPFPayloadScanner.getInstance()
                        .getPreSignedUrlFields(holder, payloadToUpdate.getRight())
                        .flatMap(urlFields -> {
                            logger.debug(() -> "Found presignedUrl fields " + urlFields + " for "
                                    + "payloadSchemaName " + payloadToUpdate.getRight());
                            ObjectMapper mapper = new ObjectMapper();
                            Map<String, Object> map = mapper.convertValue(payloadToUpdate.getLeft(),
                                    new TypeReference<>() {
                                    });
                            return mpfS3Helper.copyPresignedUrlsToMPFS3Location(urlFields,
                                    map,
                                    payloadToUpdate.getRight(),
                                    message, clientRx, logger);
                        }))
                .flatMap(updatedInnerPayload ->
                        MessageUtils.getUpdatedPayloadForOutgoingMessage(message, updatedInnerPayload))
                .map(message::withPayload);
    }

    /**
     * Create outbound message if the outgoing message should be sent cross region.
     *
     * @param message              Outgoing message
     * @param s3ClientRx           Worldview s3 client
     * @param wasMessagePreCreated Flag for whether message was created before invoking the message client
     *
     * @return Single of outbound message wrapping given message if multi-region. Otherwise, single of given message.
     */
    private Single<Message> createOutboundMessageIfNeeded(Message message, S3ClientRx s3ClientRx,
                                                          boolean wasMessagePreCreated) {
        return getCurrentTlRegionFromMessage(message, wasMessagePreCreated)
                .map(currentTlRegion -> MultiRegionMessageUtils.isOutgoingMessageMultiRegion(message, currentTlRegion))
                .flatMap(isMultiRegionMessage -> isMultiRegionMessage
                        ? saveMultiRegionMessageToS3(message, s3ClientRx)
                        .andThen(Single.defer(() -> createPayloadWithEncodedMessageOrMessageFile(message, s3ClientRx)))
                        .flatMap(outboundMessagePayload -> message.getMessageClass() == MPFMessageClass.FACT
                                ? NotificationMessageUtils.createOutboundMpfFactMessage(outboundMessagePayload,
                                message.getContext().getHeaders(), logger, Optional.empty(), false)
                                : RequestMessageUtils.createOutboundMpfRequestMessage(message,
                                outboundMessagePayload, logger, Optional.empty(), false))
                        : Single.just(message));
    }

    /**
     * Get the current TL region either from the passed message (if it was not pre-created or origin is the
     * same as destination) or from Redis.
     *
     * @param message              Outgoing message
     * @param wasMessagePreCreated Flag for whether message was created before invoking the message client
     * @return the AWS region
     */
    private Single<String> getCurrentTlRegionFromMessage(Message message, boolean wasMessagePreCreated) {

        String origin = message.getOriginatingTLRegion();
        String destination = message.getDestinationTLRegion();
        if (origin != null && (!wasMessagePreCreated || Objects.equals(origin, destination))) {
            return Single.just(origin);
        } else {
            return MultiRegionMessageUtils.getCurrentTLRegion(logger)
                    .map(optionalCurrentRegion ->
                            optionalCurrentRegion.orElseThrow(() -> new IllegalStateException("Unable to determine "
                                    + "whether message should be sent multi-region.")));
        }
    }
}
