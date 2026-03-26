/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.context.transport;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.reflect.TypeToken;
import com.google.gson.Gson;
import com.tracelink.dnp.adminutils.FactGeneratorUtils;
import com.tracelink.dnp.adminutils.TimerFactHolder;
import com.tracelink.dnp.adminutils.TimerRequestHolder;
import com.tracelink.dnp.adminutils.memcached.TLMemcachedClient;
import com.tracelink.dnp.adminutils.memcached.TLMemcachedClientConfig;
import com.tracelink.dnp.adminutils.memcached.TLMemcachedClientRegistry;
import com.tracelink.dnp.adminutils.mpf.AdminMessageOptions;
import com.tracelink.dnp.adminutils.mpf.message.MPFMessageState;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageRequestDetail;
import com.tracelink.dnp.adminutils.mpf.message.MessageStackEntry;
import com.tracelink.dnp.adminutils.tracing.TLOperation;
import com.tracelink.dnp.adminutils.workflow.TransactionProcessStatus;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.messages.MPFMessageClass;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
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
import com.tracelink.dnp.sdk.context.worldview.rx.WorldviewWorkflowHelper;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.mpf.adapter.MessageAdapterV2Impl;
import com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaProducer;
import com.tracelink.dnp.sdk.mpf.message.MPFMessageStateHolder;
import com.tracelink.dnp.sdk.mpf.message.v2.MPFIntermediateMessageV2;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageKeyUtils;
import com.tracelink.dnp.sdk.mpf.utils.EventClientHolder;
import com.tracelink.dnp.sdk.mpf.utils.MPFPayloadScanner;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Helper;
import com.tracelink.dnp.sdk.mpf.utils.MessageTimerUtils;
import com.tracelink.dnp.sdk.mpf.utils.MessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.NotificationMessageUtils;
import com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils;
import com.tracelink.dnp.sdk.tracing.impl.TLOpenTelemetryClientVertxImpl;
import com.tracelink.dnp.sdk.tracing.operation.OperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.DispatchMemoOperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.ProcessMessageOperationInformation;
import com.tracelink.dnp.sdk.tracing.operation.impl.SendEventOperationInformation;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;
import com.tracelink.wv.utils.factgen.DeltaCalculator;
import com.tracelink.wv.utils.factgen.FactGenerator;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.tracing.TracingPolicy;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.io.FilenameUtils;
import org.apache.commons.lang3.NotImplementedException;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

import static com.tracelink.dnp.sdk.mpf.message.MPFMessageStateHolder.MESSAGE_STATE_PREFIX;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.KAFKA_STORAGE_PAYLOAD_SIZE_KEY;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.createRetrialConfigurationIfNeeded;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.MULTIREGION_PROCESSOR_MESSAGE_COUNT;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.createOutboundPayloadWithEncodedMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.createOutboundPayloadWithMessageFile;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.isForwardingOutboundMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MultiRegionMessageUtils.isOutgoingMessageMultiRegion;
import static com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils.isResponseOrErrorMessageClass;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_CLASS_MISSING;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.MESSAGE_TYPE_OR_PAYLOAD_IS_EMPTY;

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
    private TLContext context;
    private final Timer kafkaMetricTimer;
    private final DistributionSummary kafkaMetricRecordSize;
    private final DistributionSummary kafkaMetricThrottle;
    private final MPFContextReqsCarrier contextReqs;
    private MetricRegistry metricRegistry;
    private final TLOpenTelemetryClientVertxImpl openTelemetryClient;

    protected static final String CANCEL_MESSAGE_TIMER_TYPE = "message-service-manager:cancel-message-timer:v1";
    protected static final String MESSAGE_SERVICE_MANAGER_APP = "message-service-manager";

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
        this.mpfs3Helper = new MPFS3Helper(logger, moduleContext);
        this.moduleContext = moduleContext;
        this.vertx = vertx;
        this.contextReqs = contextReqs;

        //Metrics
        metricRegistry = ModuleCollection.getItem(moduleContext, MetricRegistry.class);
        if (Objects.isNull(metricRegistry)) {
            metricRegistry = new MetricRegistry(moduleContext);
            ModuleCollection.addItems(moduleContext, metricRegistry);
        }
        kafkaMetricTimer = metricRegistry.timer("kafka.request.latency");
        kafkaMetricRecordSize = metricRegistry.summary("kafka.request.size.bytes");
        kafkaMetricThrottle = metricRegistry.summary("kafka.throttle.time");
        this.openTelemetryClient = new TLOpenTelemetryClientVertxImpl(vertx, logger);
    }

    protected MessageClientBase(MessageClientBase client, HeadersImpl headers, ContextLogger logger) {
        this.logger = logger;
        this.header = headers.getRequestHeader();
        this.mpfs3Helper = new MPFS3Helper(logger, client.moduleContext);
        this.moduleContext = client.moduleContext;
        this.vertx = client.vertx;
        this.context = client.context;
        this.contextReqs = client.contextReqs;
        this.kafkaMetricTimer = client.kafkaMetricTimer;
        this.kafkaMetricRecordSize = client.kafkaMetricRecordSize;
        this.kafkaMetricThrottle = client.kafkaMetricThrottle;
        this.metricRegistry = client.metricRegistry;
        this.openTelemetryClient = new TLOpenTelemetryClientVertxImpl(client.vertx, logger);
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
                                header, Optional.empty(), messageOptions, header.getContext().getEventId());
                    }
                });
    }


    /**
     * Create outboundMessage payload with encodedMessage or MessageFile depending on the size of the message
     *
     * @param message message to send outbound
     * @return Outbound message payload with appS3Message or presignedS3MessageFile.
     */
    private Single<ForwardingOutboundMpfMessageV1> createPayloadWithEncodedMessageOrMessageFile(Message message) {
        // TODO TL-1282: Move kafkaStoragePayloadSize from app config to deployment config
        return Json.encode(message)
                .toSingle()
                .flatMap(msg -> msg.length() < MapUtils.getInteger(moduleContext.getConfigMap(),
                        KAFKA_STORAGE_PAYLOAD_SIZE_KEY, MAX_PAYLOAD_SIZE_KAFKA_STORAGE_DEFAULT)
                        ? Single.just(createOutboundPayloadWithEncodedMessage(msg, message.getDestinationTLRegion()))
                        : saveMultiRegionMessageToS3Transfer(message)
                        .map(fullS3Key ->
                                createOutboundPayloadWithMessageFile(fullS3Key, message.getDestinationTLRegion())));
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
                        ? Completable.error(new IllegalArgumentException("MessageClass is missing for messageType "
                        + redisMessageType.getMessageTypeFqn()))
                        : NotificationMessageUtils.createFactMessage(logger, messageType, payloadObject, header,
                                Optional.empty(), messageOptions, header.getContext().getEventId())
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
                // Reset totalMessageSize since it will be recalculated in sendKafkaMessage
                .andThen(Completable.defer(() -> sendKafkaMessage(message.withTotalMessageSize(0), false, true, true,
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
        AtomicReference<ProcessMessageOperationInformation> operationInfoRef = new AtomicReference<>();
        AtomicReference<TLOperation> operationRef = new AtomicReference<>();
        return NotificationMessageUtils.validateFact(factHolder.getMessageType(), factHolder.getPayload())
                .flatMapCompletable(redisMessageType -> redisMessageType.getMessageClass() == null
                        ? Completable.error(new IllegalArgumentException("MessageClass is missing for messageType "
                        + redisMessageType.getMessageTypeFqn()))
                        : NotificationMessageUtils.createFactMessageFromTimer(logger, header, factHolder)
                        // Set the retry count on the message
                        .map(message -> message.withCurrentRetryCount(
                                Optional.ofNullable(factHolder.getCurrentRetryCount()).orElse(0)))
                        .map(message -> {
                            if (message.getContext() != null && message.getContext().getHeaders() != null) {
                                logger.info("MPF Tracing Inside timerPublishFactBase ->"
                                        + " enableTracing: {}, licensePlate: {}, messageType: {}",
                                        message.getContext().getHeaders().getEnableTracing(),
                                        message.getContext().getHeaders().getLicensePlate(),
                                        message.getMessageType());
                            }
                            operationInfoRef.set(buildSpanOperationInfo(message, message.getMessageProcessingId()));
                            initiateSpan(operationInfoRef.get()).onSuccess(operationRef::set);
                            return message;
                        })
                        .flatMapCompletable(messageInternalV2 -> sendKafkaMessage(messageInternalV2, false, true,
                                false, new EventClientHolder(context), factHolder.getTargetApplication()))
                        .doOnEvent(ex -> {
                            if (operationRef.get() != null) {
                                endSpan(operationRef.get(), operationInfoRef.get(), ex);
                            }
                        }));
    }

    /**
     * The method to publish Request via a timer payload.
     * Also sets the inherited timer values.
     * Note:  Only use this method if assured that the timer is executing a request.
     * If it may also be a response, then call
     * {@link #timerPublishRequestOrResponseBase(TimerRequestHolder)}
     *
     * @param requestHolder timerRequestHolder with all params
     * @return - Completable
     */
    protected Completable timerPublishRequestBase(TimerRequestHolder requestHolder) {
        return validateTimerFields(requestHolder).toSingleDefault(
                        new Gson().fromJson(requestHolder.getStack(),
                                new TypeToken<ArrayList<MessageStackEntry>>() {}.getType()))
                .flatMap(listFromGson ->
                        MessageTimerUtils.updateStackForTimerRequest((List<MessageStackEntry>) listFromGson))
                .flatMapCompletable(listFromGson -> RequestMessageUtils.validateRequest(requestHolder.getMessageType(),
                                requestHolder.getMessageService(), requestHolder.getPayload())
                        .andThen(Single.defer(() -> RequestMessageUtils.createRequestFromTimer(logger,
                                header, Optional.empty(), listFromGson, requestHolder)))
                        .flatMapCompletable(message -> updateMessagePayloadForUploadIfNeeded(message, mpfs3Helper,
                                new EventClientHolder(context))
                                .flatMapCompletable(updatedMessage -> createOutboundMessageIfNeeded(updatedMessage)
                                        .flatMapCompletable(outboundMessage ->
                                                sendMessageAndUpdateChildList(message, outboundMessage)))));
    }

    /**
     * Send message to kafka and then update the parent's child list if needed.
     *
     * @param message           Request message
     * @param outboundMessage   Message to send to kafka
     * @return  Completable
     */
    private Completable sendMessageAndUpdateChildList(Message message, Message outboundMessage) {
        return sendKafkaMessage(outboundMessage.clone(), false, false, false, new EventClientHolder())
                .andThen(Completable.defer(() -> updateChildList(message, outboundMessage)));
    }

    /**
     * Adds the given message to the parent's child list if it is not a forwarding outbound message.'
     *
     * @param message         The request message to add to child list.
     * @param outboundMessage The outbound message if the request message is multi-region, else same as message..
     * @return A Completable that completes when the child list is updated successfully or fails with an error.
     */
    private Completable updateChildList(Message message, Message outboundMessage) {
        return Single.fromCallable(() -> isForwardingOutboundMessage(message))
                .flatMapCompletable(isFwdOutboundMsg -> isFwdOutboundMsg
                        ? Completable.complete()
                        : RequestMessageUtils
                        .updateChildListForRequestMessage(logger, message, mpfs3Helper, outboundMessage)
                        .ignoreElement()
                        .onErrorComplete(err -> {
                            logger.warn("Failed to update child list for parent of message with id "
                                    + message.getMessageProcessingId(), err);
                            return true;
                        }));
    }

    /**
     * Create the outbound message if  needed.
     *
     * @param updatedMessage the updated message
     * @return Single of Message
     */
    private Single<Message> createOutboundMessageIfNeeded(Message updatedMessage) {
        return Single.fromCallable(() -> isForwardingOutboundMessage(updatedMessage))
                .flatMap(isFwdOutboundMsg -> isFwdOutboundMsg
                        ? Single.just(updatedMessage)
                        : createOutboundMessageIfNeeded(updatedMessage, updatedMessage.getOriginatingTLRegion()));
    }

    /**
     * Create outbound message if the outgoing message should be sent cross region.
     *
     * @param message       Outgoing message
     * @param currentRegion The current or originating message region
     * @return Single of outbound message wrapping given message if multi-region. Otherwise, single of given message.
     */
    private Single<Message> createOutboundMessageIfNeeded(Message message,
                                                          String currentRegion) {
        return Single.fromCallable(() -> MultiRegionMessageUtils.isOutgoingMessageMultiRegion(message, currentRegion))
                .flatMap(isMultiRegionMessage -> isMultiRegionMessage
                        ? saveMultiRegionMessageToS3(message)
                        .andThen(Single.defer(() -> createPayloadWithEncodedMessageOrMessageFile(message)))
                        .flatMap(outboundMessagePayload -> message.getMessageClass() == MPFMessageClass.FACT
                                ? NotificationMessageUtils.createOutboundMpfFactMessage(outboundMessagePayload,
                                message.getContext().getHeaders(), logger, Optional.empty(),
                                message.getRetrialConfiguration(), message.getParentProcessingId())
                                : RequestMessageUtils.createOutboundMpfRequestMessage(message,
                                outboundMessagePayload, logger, Optional.empty()))
                        : Single.just(message));
    }

    /**
     * The method to publish Response via a timer payload.  This method is protected since there are no use cases where
     * we know in advance the timer is publishing a response.
     *
     * @param requestHolder timerRequestHolder with all params
     * @return Completable
     */
    protected Completable timerPublishResponseBase(TimerRequestHolder requestHolder) {
        return RequestMessageUtils.createResponseFromTimer(logger, header,
                        requestHolder, mpfs3Helper, Optional.empty())
                .flatMapCompletable(message -> sendKafkaMessage(message, false, true, true,
                        new EventClientHolder(context)));
    }

    /**
     * The method to publish a request or a response via a timer payload.  Whether it is a request or a response will be
     * determined from the type config from Redis.  If not a request, response, or error response, this method will
     * throw an error.
     *
     * @param requestHolder timerRequestHolder with all params
     * @return Completable
     */
    protected Completable timerPublishRequestOrResponseBase(TimerRequestHolder requestHolder) {
        return validateTimerFields(requestHolder).andThen(Completable.defer(() ->
                MessageUtils.getMessageType(requestHolder.getMessageType())
                        .flatMapCompletable(config -> {
                            MPFMessageClass messageClass = MPFMessageClass.valueOf(config.getMessageClass().name());
                            if (messageClass.isRequest) {
                                return timerPublishRequestBase(requestHolder);
                            } else if (isResponseOrErrorMessageClass(messageClass)) {
                                return timerPublishResponseBase(requestHolder);
                            }
                            return Completable.error(new MPFBadRequestException("Invalid messageType "
                                    + config.getMessageTypeFqn() + " for sending request or response."));
                        })));
    }

    /**
     * Validate that the fields present to create a request or response are present on the timer holder.
     *
     * @param requestHolder The timer holder.
     * @return Completable representing validation result.
     */
    private Completable validateTimerFields(TimerRequestHolder requestHolder) {
        return RequestMessageUtils.validateEmptyRequestFields(
                requestHolder.getMessageType(),
                requestHolder.getMessageService(),
                requestHolder.getPayload()
        );
    }

    /**
     * Unpauses a message flow with an updated payload - for internal SDK use only.
     *
     * @param payload               Updated object information
     * @param messageProcessingId   MessageProcessingID from original MPF Message that was paused
     * @param ownerId               OwnerID from paused message
     * @return Completable if successful
     */
    public Completable unpauseTransactionWorkflowBase(
            TLObject payload, String messageProcessingId, String ownerId) {
        return Json.encode(payload).toSingle().flatMapCompletable(json ->
                sendUpdatedTransactionForUnpause(json, messageProcessingId, ownerId, new EventClientHolder(context)));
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
     *  V1 start processing no longer used.
     *
     * @return  completable
     */
    protected Completable startProcessingBase() {
        return Completable.error(new NotImplementedException("Start Processing is no longer implemented"));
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
     * Retrieve and decode the message file from S3 using its key
     *
     * @param s3MessageKey the full S3 message key.
     * @return The decoded message file
     */
    public Single<Message> getDecodedMessageFile(String s3MessageKey) {
        return mpfs3Helper.getAndDecodeS3File(s3MessageKey, logger);
    }

    /**
     * Function to set a provided message state in memcached by message processing ID
     *
     * @param messageProcessingId the full S3 message key.
     * @param messageState the enum MPFMessageState to be set in memcached
     * @return Completable
     */
    public Completable setMessageStateInMemcachedByMessageProcessingId(String messageProcessingId,
                                                                       MPFMessageState messageState) {
        MPFMessageStateHolder messageStateToUpdate = new MPFMessageStateHolder();
        messageStateToUpdate.setMessageProcessingIdKey(messageProcessingId);
        messageStateToUpdate.setMessageState(messageState);

        int ttl = EnvironmentUtils.getMessageStateCacheExpiryMinutes() * 60;

        return getMemcachedClient()
                .flatMap(client -> client.set(messageStateToUpdate.getMessageStateKeyForMemcached(),
                        messageStateToUpdate.getMessageStateValueForMemcached(), ttl))
        .doOnError(err -> logger.error("Failed to update message state in Memcached with key '"
                + messageStateToUpdate.getMessageStateKeyForMemcached() + "' and value '"
                + messageStateToUpdate.getMessageStateValueForMemcached() + "'", err))
        .ignoreElement();
    }

    /**
     * Resend the message at the given S3 message key after it ended up in the DLQ.
     *
     * @param s3MessageKey the full S3 message key.
     * @return Completable
     */
    public Completable sendUpdatedMessageForReplay(String s3MessageKey) {
        return mpfs3Helper.getAndDecodeS3File(s3MessageKey, logger)
                .flatMap(this::createMessageForReplay)
                .flatMapCompletable(this::sendMessageUnsafe);
    }

    /**
     * Create an message for replaying the original (failed) message.  For facts, basically a clone of the original
     * message is sent.  For error responses, the information from the original request which triggered the error is set
     * on the new message.
     *
     * @param messageToReplay the message which needs to be massaged.
     * @return the newly created outbound message which can be used to replay the original failed message.
     */
    private Single<Message> createMessageForReplay(Message messageToReplay) {
        return getCurrentRegionFromMessageOrRedis(messageToReplay)
                .flatMap(currentRegion -> {
                    // Clone the original.
                    Message message = messageToReplay.clone();
                    long estimatedPresignedUrlSize;
                    // Massage the message if needed.
                    MessageRequestDetail requestDetail = messageToReplay.getS3Details().getRequestDetails();
                    if (requestDetail != null) {
                        // messageToReplay is a response, not a fact or request.

                        // copy the nested values from the original reuest back to the top level.
                        message.withMessageType(requestDetail.getRequestMessageType())
                                .withMessageService(requestDetail.getRequestMessageService())
                                .withPayloadSchemaName(requestDetail.getRequestPayloadSchemaName())
                                .withMessageClass(requestDetail.getRequestMessageClass())
                                .withPartitionGroupConfiguration(requestDetail.getRequestPartitionGroupConfiguration())
                                // Copy the original retrial configuration or instantiate a new one if not available.
                                .withRetrialConfiguration(createRetrialConfigurationIfNeeded(
                                        requestDetail.getRequestRetrialConfiguration()))
                                .withContext(requestDetail.getRequestMessageContext())
                                .withPayload(requestDetail.getRequestPayload())
                                .withTotalMessageSize(requestDetail.getRequestTotalMessageSize())
                                // the originating and destination region should be flipped
                                .withDestinationTLRegion(messageToReplay.getOriginatingTLRegion())
                                .withOriginatingTLRegion(messageToReplay.getDestinationTLRegion());

                        // nullify the nested object.
                        message.getS3Details().withRequestDetails(null);
                        estimatedPresignedUrlSize =
                                message.getTotalMessageSize() - Json.encode(message).orElse("").length();
                    } else if (isOutgoingMessageMultiRegion(message, currentRegion)) {
                        // MR facts/requests replayed from origin region will only have url size in totalMessageSize
                        estimatedPresignedUrlSize = message.getTotalMessageSize();
                    } else {
                        estimatedPresignedUrlSize =
                                message.getTotalMessageSize() - Json.encode(message).orElse("").length();
                    }
                    // Reset the retry count to allow out-of-pod retries for the replay
                    message.setCurrentRetryCount(0);
                    // Estimate the size of pre-signed urls based on the message file size.
                    // Replayed message file size will be added when message is published.
                    message.setTotalMessageSize(Math.max(0, estimatedPresignedUrlSize));
                    // New message should have fresh context variables and published time.
                    message.setContextVariables(new HashMap<>());

                    long currentTime = MessageUtils.getTimeNow();
                    message.setMessagePublishedTime(currentTime);
                    // Adding current time to indicating a message replay.
                    message.getMessageReplayTimes().add(currentTime);

                    return this.removeCompletedStatusFromMemcached(message.getMessageProcessingId())
                            // track the replayed message in its parents child list.
                            .andThen(Single.defer(() -> updateParentMessageForReplay(message, currentRegion)));
                });
    }

    /**
     * Wraps replayMessage in an outbound message if this is a cross-region situation and
     * updates the parent's child list with the replayMessage.
     *
     * @param replayMessage the message being replayed
     * @param currentRegion current TL region
     * @return the original replayMessage, or a new version of it wrapped in an outbound wrapper.
     */
    private Single<Message> updateParentMessageForReplay(Message replayMessage, String currentRegion) {
        return createOutboundMessageIfNeeded(replayMessage, currentRegion)
                .flatMap(outboundMessage -> RequestMessageUtils.updateChildListForRequestMessage(
                        logger, replayMessage, mpfs3Helper, outboundMessage)
                        .onErrorReturn(err -> {
                            logger.warn("Failed to update child list for parent of message with key "
                                    + replayMessage.getS3MessageKey(), err);
                            return outboundMessage;
                        }));
    }

    /**
     * Saves the given multi region message to S3 to the static bucket of the originating region.
     *
     * @param message Multi-region message to save to S3.
     * @return Completable
     */
    private Completable saveMultiRegionMessageToS3(Message message) {
        Counter multiRegionMessageCounter = metricRegistry.counter(MULTIREGION_PROCESSOR_MESSAGE_COUNT);
        multiRegionMessageCounter.increment();
        return mpfs3Helper.saveMPFMessageToS3(message, MessageKeyUtils.determineS3MessageKey(message))
                .ignoreElement();
    }

    /**
     * Saves the given multi region message to S3 to the transfer bucket of the originating region.
     *
     * @param message Multi-region message to save to S3.
     * @return Full S3 message key that references the message in the transfer bucket.
     */
    private Single<String> saveMultiRegionMessageToS3Transfer(Message message) {
        return mpfs3Helper.saveMPFMessageToTransferS3(message);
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
    protected Completable sendKafkaMessage(Message message, boolean validatePayload,
                                           boolean updatePayloadForPresignedUrls, boolean wasMessagePreCreated,
                                           EventClientHolder holder) {
        AtomicReference<ProcessMessageOperationInformation> operationInfoRef = new AtomicReference<>();
        AtomicReference<TLOperation> operationRef = new AtomicReference<>();
        operationInfoRef.set(buildSpanOperationInfo(message, message.getMessageProcessingId()));
        // Added Logging for testing
        if (message.getContext() != null && message.getContext().getHeaders() != null) {
            logger.info("MPF Tracing Inside sendKafkaMessage-> enableTracing: {}, licensePlate: {}, messageType: {}",
                    message.getContext().getHeaders().getEnableTracing(),
                    message.getContext().getHeaders().getLicensePlate(),
                    message.getMessageType());
        } else {
            logger.warn("MPF Tracing Inside sendKafkaMessage -> Message Context or Headers are null!");
        }

        return initiateSpan(operationInfoRef.get())
                .onSuccess(operationRef::set)
                .toCompletable()
                .andThen(Completable.defer(() -> sendKafkaMessage(message,
                validatePayload, updatePayloadForPresignedUrls, wasMessagePreCreated, holder, null)
                .doOnEvent(ex -> {
                    if (operationRef.get() != null) {
                        endSpan(operationRef.get(), operationInfoRef.get(), ex);
                    }
                })));
    }

    /**
     * Submits the message to Kafka and S3. V2 implementation.
     *
     * @param message                       Message to submit
     * @param validatePayload               Flag for validating the payload
     * @param updatePayloadForPresignedUrls Flag for updating payload presignedUrl fields
     * @param wasMessagePreCreated          Flag for whether message was created before invoking the message client
     * @param holder                        Object holding event client for large payload support
     * @param targetApplication             Application to target message at
     * @return Completable for success of submitting the message
     */
    protected Completable sendKafkaMessage(Message message, boolean validatePayload,
                                         boolean updatePayloadForPresignedUrls, boolean wasMessagePreCreated,
                                         EventClientHolder holder, String targetApplication) {
        return (validatePayload ? validateMessagePayload(message) : Completable.complete())
                .andThen(Single.defer(() -> MessageAdapterV2Impl.createUploadMessageAdapter(mpfs3Helper, moduleContext,
                                contextReqs, logger, context))
                        .flatMap(adapter -> (updatePayloadForPresignedUrls
                                ? updateMessagePayloadForUploadIfNeeded(message, mpfs3Helper, holder)
                                : Single.just(message))
                                .flatMap(updatedMessage -> createOutboundMessageIfNeeded(updatedMessage,
                                        wasMessagePreCreated ? updatedMessage.getDestinationTLRegion()
                                                : updatedMessage.getOriginatingTLRegion()))
                                .flatMap(updatedMessage -> adapter
                                        .uploadMessageToS3(updatedMessage)
                                        .map(uploadPair -> Pair.of(adapter, uploadPair)))))
                .doOnSuccess(ign -> kafkaMetricThrottle.record(
                        MessageUtils.getTimeNow() - message.getMessagePublishedTime()))
                .flatMap(uploadPair -> uploadPair.getKey().createKafkaMessage(
                        uploadPair.getValue().getKey(),
                        uploadPair.getValue().getValue(),
                        null, targetApplication))
                .flatMapCompletable(record -> MPFKafkaProducer.getInstance().publishKafkaMessage(record))
                .observeOn(Schedulers.io());
    }

    /**
     * Unpauses a transaction workflow.
     *
     * @param payload             Updated payload info for unpause
     * @param messageProcessingId MessageProcessingID from original MPF Message that was paused
     * @param ownerId             OwnerID from paused message
     * @param holder              Object holding event client for large payload support
     * @return Completable if successful
     */
    private Completable sendUpdatedTransactionForUnpause(
            String payload, String messageProcessingId, String ownerId, EventClientHolder holder) {
        return Single.fromCallable(() -> MPFS3Helper.generateStaticNewS3KeyForV2Message(
                messageProcessingId, ownerId, header.getDataspace()))
                .flatMapCompletable(s3KeyRelative -> mpfs3Helper.getAndDecodeS3File(s3KeyRelative, logger)
                        .onErrorResumeNext(err -> Single.error(new BadRequestException(
                                "Message being unpaused does not exist for " + s3KeyRelative)))
                        .flatMap(this::validateTransactionForUnpause)
                        .flatMapCompletable(pausedTransaction -> {
                            pausedTransaction.setPayload(payload);
                            pausedTransaction.setMessageState(null);
                            return removeCompletedStatusFromMemcached(
                                    MessageUtils.getLatestMessageStackEntry(pausedTransaction).getMessageProcessingId())
                                    .andThen(Completable.defer(() ->
                                            sendKafkaMessage(pausedTransaction, true, true, true, holder)));
                        }));
    }

    /**
     * Deletes a message's message state in memcached.
     *
     * @param messageProcessingId Message to remove state
     * @return Completable if successful
     */
    private Completable removeCompletedStatusFromMemcached(String messageProcessingId) {
        logger.debug("Removing message state from memcached for message id: {}", messageProcessingId);
        return getMemcachedClient()
                .flatMap(client -> client.delete(MESSAGE_STATE_PREFIX + messageProcessingId))
                .ignoreElement();
    }

    /**
     * Get the memcached client.
     *
     * @return Single of TLMemcachedClient
     */
    private Single<TLMemcachedClient> getMemcachedClient() {
        return TLMemcachedClientRegistry.getProvider().getClient(new TLMemcachedClientConfig()
                .withDataspace(header.getDataspace())
                .withEnvironment(EnvironmentUtils.getNamespace())
                .withAppName(moduleContext.getApplicationName()));
    }

    /**
     * Verifies that a transaction being unpaused exists and was actually paused.
     *
     * @param message payload to validate
     * @return unchanged payload
     */
    private Single<Message> validateTransactionForUnpause(Message message) {
        return JsonObject.fromJson(message.getPayload()).toSingle()
                .flatMap(pausedTransaction -> {
                    JsonObject transactionDetails = pausedTransaction.getJsonObject(JsonAttributes.TRANSACTION_DETAILS);
                    if (Objects.isNull(transactionDetails)) {
                        return Single.error(new BadRequestException(
                                "Object being unpaused is not a transaction: " + message.getS3MessageKey()));
                    } else if (!WorldviewWorkflowHelper.isStatusPaused(TransactionProcessStatus.fromValue(
                            transactionDetails.getString(JsonAttributes.PROCESS_STATUS)))
                            && !(StringUtils
                            .isNotEmpty(transactionDetails.getString(JsonAttributes.CUSTOM_TRANSITION_POST_ACTION))
                            && MPFMessageClass.TRANSACTION_RESPONSE.equals(message.getMessageClass()))) {
                        return Single.error(new BadRequestException(
                                "Transaction being unpaused is not paused: " + message.getS3MessageKey()));
                    }
                    return Single.just(message);
                });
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
                        moduleContext.getApplicationName(),
                        message.getPayload(),
                        FilenameUtils.removeExtension(message.getPayloadSchemaName()),
                        logger);
    }

    /**
     * Update any non-null presigned url fields for a message payload being uploaded from the message client.
     *
     * @param message     Message to update
     * @param mpfS3Helper MPF S3 Helper
     * @param holder      Object holding optional Event Clients
     * @return Single of updated message.
     */
    private Single<Message> updateMessagePayloadForUploadIfNeeded(Message message,
                                                                  MPFS3Helper mpfS3Helper, EventClientHolder holder) {
        return Single.fromCallable(() -> !holder.clientExists())
                .flatMap(skipUrlReplacement -> {
                    if (skipUrlReplacement) {
                        logger.warn("No event client provided. No pre-signed URL fields will "
                                + "be replaced");
                        return Single.just(message);
                    } else {
                        return updateMessagePayloadForUpload(message, mpfS3Helper, holder);
                    }
                });
    }

    /**
     * Retrieve pre-signed URL fields and update payload.
     *
     * @param message     Message
     * @param mpfS3Helper MPFS3Helper
     * @param holder      Event Client Holder Class
     * @return Single of updated Message
     */
    private Single<Message> updateMessagePayloadForUpload(Message message,
                                                          MPFS3Helper mpfS3Helper, EventClientHolder holder) {
        return MessageUtils.getPayloadToUpdateForOutgoingMessage(message)
                .flatMap(payloadToUpdate -> MPFPayloadScanner.getInstance()
                        .getPreSignedUrlFields(holder, payloadToUpdate.getRight())
                        .flatMap(urlFields -> {
                            logger.debug(() -> "Found presignedUrl fields " + urlFields + " for "
                                    + "payloadSchemaName " + payloadToUpdate.getRight());
                            return mpfS3Helper.copyPresignedUrlsToMPFS3Location(urlFields, payloadToUpdate.getLeft(),
                                            payloadToUpdate.getRight(), message, logger)
                                    .andThen(Single.defer(() -> Json.encode(payloadToUpdate.getLeft()).toSingle()));
                        }))
                .flatMap(updatedInnerPayload ->
                        MessageUtils.getUpdatedPayloadForOutgoingMessage(message, updatedInnerPayload))
                .map(message::withPayload);
    }


    /**
     * Return current region.  If the message origin and destination are the same, just return that region.
     * Otherwise, get it from Redis.  If not available in Redis, will throw an exception.
     *
     * @param message The message to consult for regions.
     * @return the current region.
     */
    private Single<String> getCurrentRegionFromMessageOrRedis(Message message) {
        String origin = message.getOriginatingTLRegion();
        String destination = message.getDestinationTLRegion();
        if (origin != null && (Objects.equals(origin, destination))) {
            return Single.just(origin);
        } else {
            return MultiRegionMessageUtils.getCurrentTLRegion(logger)
                    .map(optionalCurrentRegion ->
                            optionalCurrentRegion.orElseThrow(() -> new IllegalStateException("Unable to determine "
                                    + "whether message should be sent multi-region.")));
        }
    }

    /**
     * Builds the operation information needed for the OpenTelemetry span.
     */
    protected ProcessMessageOperationInformation buildSpanOperationInfo(
            Message message, String processingId) {

        HeadersInternalRequestHeaderV2 headers = message.getContext().getHeaders();
        String messageService = message.getMessageService();
        String messageType = message.getMessageType();

        return new ProcessMessageOperationInformation()
                .withSpanOperationType(OperationInformation.SpanOperationType.PROCESS_MESSAGE)
                .withOperationIdentifier(messageType)
                .withProcessingIdentifier(processingId)
                .withModuleName(moduleContext.getModuleName())
                .withApplicationName(moduleContext.getApplicationName())
                .withApplicationId(moduleContext.getApplicationId())
                .withDeploymentId(moduleContext.getDeploymentName())
                .withManifestId(moduleContext.getManifestId())
                .withOwnerId(headers != null && headers.getContext() != null ? headers.getContext().getOwnerId() : null)
                .withContextualOwnerId(headers != null ? headers.getContextualOwner() : null)
                .withLicensePlate(headers != null ? headers.getLicensePlate() : null)
                .withMessageService(messageService)
                .withMessageType(messageType)
                .withInternalRequestHeaders(headers);
    }

    protected Try<TLOperation> initiateSpan(ProcessMessageOperationInformation processMessageOpInfo) {
        TracingPolicy tracingPolicy = Optional.ofNullable(header.getEnableTracing())
                .filter(enable -> enable)
                .map(enable -> TracingPolicy.ALWAYS)
                .orElse(TracingPolicy.PROPAGATE);
        return openTelemetryClient.sendMessage(processMessageOpInfo, tracingPolicy)
                .recover(ex -> {
                    logger.warn("Failed to initiate span. Proceeding with sending message.", ex);
                    return null;
                });
    }

    protected Try<Void> endSpan(TLOperation operation,
            ProcessMessageOperationInformation processMessageOpInfo,
            Throwable exception) {
        return openTelemetryClient.endMessageSending(operation, processMessageOpInfo, exception)
                .recover(ex -> {
                    logger.warn("Failed to end span. Proceeding with sending message.", ex);
                    return null;
                });
    }
}