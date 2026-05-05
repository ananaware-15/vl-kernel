package com.tracelink.dnp.sdk.mpf;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.FactGeneratorUtils;
import com.tracelink.dnp.adminutils.TimerFactHolder;
import com.tracelink.dnp.adminutils.TimerRequestHolder;
import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.authorization.exception.TokenValidationException;
import com.tracelink.dnp.adminutils.mpf.AdminMessageOptions;
import com.tracelink.dnp.adminutils.mpf.ExternalMessageClient;
import com.tracelink.dnp.adminutils.mpf.message.MPFMessageState;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.adminutils.mpf.message.MessageContext;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.RetryableException;
import com.tracelink.dnp.api.messages.MPFVersion;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.mpfdlqmanager.markmessageaspoisonv1.MessageProcessingIdOwnerIdTypeDefinition;
import com.tracelink.dnp.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.polyglot.ApplicationEntity;
import com.tracelink.dnp.polyglot.DnpGuestContext;
import com.tracelink.dnp.polyglot.PolyglotSource;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupRegistry;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.transport.rx.MessageClientRxImpl;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.mpf.utils.MPFS3Client;
import com.tracelink.dnp.sdk.mpf.utils.RequestMessageUtils;
import com.tracelink.dnp.sdk.smclient.rx.VaultKeyLoaderFactory;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.utils.factgen.DeltaCalculator;
import com.tracelink.wv.utils.factgen.FactGenerator;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.NotImplementedException;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;
import org.apache.commons.lang3.tuple.Pair;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.recreateWithSanitizedMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MPFErrorHandlingUtil.sanitizeMessage;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.MULTIREGION_GET_PRESIGNED_MESSAGE_TIMER;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DNP_RUNTIME_APP_NAME;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DNP_RUNTIME_MODULE_NAME;

public class ExternalMessageClientImpl implements ExternalMessageClient {
    static final String EXPIRED_URL_CONTENTS = "<Message>Request has expired</Message>";
    static final String INVALID_NULL_OUTBOUND_DATA = "outboundMpfMessage or its data is empty";
    static final String INVALID_BLANK_OUTBOUND_FIELDS =
            "Both outboundMpfMessage.data.appS3Message and outboundMpfMessage.data.presignedS3MessageFile are blank";

    private final Vertx vertx;
    private final ModuleContext moduleContext;
    private final ContextLogger defaultLogger;
    private MPFContextReqsCarrier mpfContextReqsCarrier;
    private DnpContextRx context;
    private final Timer presignedS3MessageTimer;

    ExternalMessageClientImpl() {
        Map<String, Object> moduleConfigMap = Map.of(
                "initialOwner", GlobalConstants.PROMETHEUS_OWNER_ID,
                "initialOutboundDataSpace", GlobalConstants.STARTUP_DATASPACE);

        this.vertx = VertxUtils.getInstance().getVertx().orElseGet(Vertx::vertx);
        this.moduleContext = ModuleContext.builder()
                .withConfigMap(moduleConfigMap)
                .withModuleClassLoader(this.getClass().getClassLoader())
                .withAppName(DNP_RUNTIME_APP_NAME)
                .withModuleName(String.join(".", DNP_RUNTIME_APP_NAME, DNP_RUNTIME_MODULE_NAME))
                .build();
        MetricRegistry metricRegistry = new MetricRegistry(moduleContext);
        ModuleCollection.addItems(moduleContext, metricRegistry);
        this.defaultLogger = Utils.createStartUpLogger(getClass(), moduleContext);
        this.presignedS3MessageTimer = metricRegistry.timer(MULTIREGION_GET_PRESIGNED_MESSAGE_TIMER);
    }

    Single<ExternalMessageClient> initialize() {
        return PrefixLookupRegistry.getProvider().getManager(defaultLogger, moduleContext.getConfigMap())
                .flatMap(manager -> {
                    MPFContextReqsCarrier contextReqsCarrier = new MPFContextReqsCarrier(
                            VaultKeyLoaderFactory.getVaultKeyLoader().blockingGet(),
                            manager,
                            new PolicyVerifier(vertx),
                            null);
                    return initialize(contextReqsCarrier);
                });
    }

    Single<ExternalMessageClient> initialize(MPFContextReqsCarrier contextReqsCarrier) {
        mpfContextReqsCarrier = contextReqsCarrier;
        return createContext()
                .doOnSuccess(ctx -> context = ctx)
                .doOnError(ex -> defaultLogger.error("Failed to create DNP context", ex))
                .flatMapSingle(ctx -> Single.just(this));
    }

    /**
     * Publish a fact, bypassing schema validation.
     * This fact will not have large payload support, meaning no URLs will be replaced
     *
     * @param header      - Internal request header
     * @param messageType - Message type
     * @param payload     - Message payload in JSON form
     * @return Completable
     */
    @Override
    public Completable publishFactUnsafe(HeadersInternalRequestHeaderV2 header,
                                         String messageType,
                                         String payload) {
        ContextLogger logger = Utils.createLogger(header, ExternalMessageClient.class, moduleContext);
        var client = new MessageClientRxImpl(logger, header, moduleContext, vertx, null,
                mpfContextReqsCarrier);
        return client.publishFactBaseUnsafe(messageType, payload);
    }

    /**
     * Publish a fact with large payload support, bypassing schema validation.
     *
     * @param header      - Internal request header
     * @param messageType - Message type
     * @param payload     - Message payload in JSON form
     * @param eventClient - Used to make event call to retrieve the payload schema
     * @return Completable
     */
    @Override
    public Completable publishFactUnsafe(HeadersInternalRequestHeaderV2 header,
                                         String messageType,
                                         String payload,
                                         EventClientRx eventClient) {
        ContextLogger logger = Utils.createLogger(header, ExternalMessageClient.class, moduleContext);
        var client = new MessageClientRxImpl(logger, header, moduleContext, vertx, null,
                mpfContextReqsCarrier);
        return client.publishFactBaseUnsafe(messageType, payload, eventClient);
    }

    /**
     * Publish a fact with large payload support and admin message options, bypassing schema validation.
     *
     * @param header         - Internal request header
     * @param messageType    - Message type
     * @param payload        - Message payload in JSON form
     * @param eventClient    - Used to make event call to retrieve the payload schema
     * @param messageOptions - Admin message options
     * @return Completable
     */
    @Override
    public Completable publishFactUnsafe(HeadersInternalRequestHeaderV2 header, String messageType, TLObject payload,
                                         EventClientRx eventClient, AdminMessageOptions messageOptions) {
        ContextLogger logger = Utils.createLogger(header, ExternalMessageClient.class, moduleContext);
        var client = new MessageClientRxImpl(logger, header, moduleContext, vertx, null,
                mpfContextReqsCarrier);
        return client.publishFactAdminBase(messageType, payload, populateAdminMessageOptionDefaults(messageOptions),
                eventClient);
    }

    /**
     * Send a request, bypassing schema validation.
     * This request will not have large payload support, meaning no URLs will be replaced
     *
     * @param header         - Internal request header
     * @param messageType    - Message type
     * @param messageService - Message service
     * @param payload        - Message payload
     * @return Completable
     */
    @Override
    public Completable sendRequestUnsafe(HeadersInternalRequestHeaderV2 header,
                                         String messageType,
                                         String messageService,
                                         TLObject payload) {
        ContextLogger logger = Utils.createLogger(header, ExternalMessageClient.class, moduleContext);
        var client = new MessageClientRxImpl(logger, header, moduleContext, vertx, null,
                mpfContextReqsCarrier);
        return client.sendRequestUnsafe(messageType, messageService, payload);
    }

    /**
     * Send a request with large payload support, bypassing schema validation
     *
     * @param header         - Internal request header
     * @param messageType    - Message type
     * @param messageService - Message service
     * @param payload        - Message payload
     * @param eventClient    - Used to make event call to retrieve the payload schema
     * @return Completable
     */
    @Override
    public Completable sendRequestUnsafe(HeadersInternalRequestHeaderV2 header,
                                         String messageType,
                                         String messageService,
                                         TLObject payload,
                                         EventClientRx eventClient) {
        ContextLogger logger = Utils.createLogger(header, ExternalMessageClient.class, moduleContext);
        var client = new MessageClientRxImpl(logger, header, moduleContext, vertx, null,
                mpfContextReqsCarrier);
        return client.sendRequestUnsafe(messageType, messageService, payload, new MessageOptions(), eventClient);
    }

    /**
     * Send a request, bypassing schema validation.
     * This request will not have large payload support, meaning no URLs will be replaced
     *
     * @param header         - Internal request header
     * @param messageType    - Message type
     * @param messageService - Message service
     * @param payload        - Message payload
     * @param messageOptions - Message options
     * @return Completable
     */
    @Override
    public Completable sendRequestUnsafe(HeadersInternalRequestHeaderV2 header,
                                         String messageType,
                                         String messageService,
                                         TLObject payload,
                                         MessageOptions messageOptions) {
        ContextLogger logger = Utils.createLogger(header, ExternalMessageClient.class, moduleContext);
        var client = new MessageClientRxImpl(logger, header, moduleContext, vertx, null,
                mpfContextReqsCarrier);
        return client.sendRequestUnsafe(messageType, messageService, payload, messageOptions);
    }

    /**
     * Send a request with large payload support, bypassing schema validation.
     *
     * @param header         - Internal request header
     * @param messageType    - Message type
     * @param messageService - Message service
     * @param payload        - Message payload
     * @param messageOptions - Message options
     * @param eventClient    - Used to make event call to retrieve the payload schema
     * @return Completable
     */
    @Override
    public Completable sendRequestUnsafe(HeadersInternalRequestHeaderV2 header,
                                         String messageType,
                                         String messageService,
                                         TLObject payload,
                                         MessageOptions messageOptions,
                                         EventClientRx eventClient) {
        ContextLogger logger = Utils.createLogger(header, ExternalMessageClient.class, moduleContext);
        var client = new MessageClientRxImpl(logger, header, moduleContext, vertx, null,
                mpfContextReqsCarrier);
        return client.sendRequestUnsafe(messageType, messageService, payload, messageOptions, eventClient);
    }

    /**
     * Send a request with large payload support and admin message options, bypassing schema validation.
     *
     * @param header         - Internal request header
     * @param messageType    - Message type
     * @param messageService - Message service
     * @param payload        - Message payload
     * @param messageOptions - Admin message options
     * @param eventClient    - Used to make event call to retrieve the payload schema
     * @return Completable
     */
    @Override
    public Completable sendRequestUnsafe(HeadersInternalRequestHeaderV2 header, String messageType,
                                         String messageService, TLObject payload, AdminMessageOptions messageOptions,
                                         EventClientRx eventClient) {
        ContextLogger logger = Utils.createLogger(header, ExternalMessageClient.class, moduleContext);
        var client = new MessageClientRxImpl(logger, header, moduleContext, vertx, null,
                mpfContextReqsCarrier);
        return client.sendRequestAdminBase(messageType, messageService, payload,
                populateAdminMessageOptionDefaults(messageOptions), eventClient);
    }

    /**
     * Replay a message that is stored in S3.  This can be used to reprocess messages that have gone in DLQ for example.
     *
     * @param dnpContextRx DNP Context
     * @param s3MessageKey the full S3 message key.
     * @return Completable
     */
    @Override
    public Completable replayMessage(DnpContextRx dnpContextRx, String s3MessageKey) {
        MessageClientRxImpl client = (MessageClientRxImpl) dnpContextRx.transport().messages();
        return client.sendUpdatedMessageForReplay(s3MessageKey);
    }

    /**
     * Default any missing values for provided admin message options.
     *
     * @param messageOptions Admin message options to populate defaults for.
     * @return Admin message options with defaulted values.
     */
    private AdminMessageOptions populateAdminMessageOptionDefaults(AdminMessageOptions messageOptions) {
        if (Objects.isNull(messageOptions)) {
            messageOptions = new AdminMessageOptions();
        }
        return messageOptions;
    }

    /**
     * Send a message object, bypassing schema validation.
     *
     * @param messageFileJson Message object to send, in JSON form
     * @return Completable
     */
    @Override
    public Completable sendMessageUnsafe(String messageFileJson) {
        return Json.IMPL.decodeValueRelaxed(messageFileJson, Message.class).toSingle()
                .flatMapCompletable(message -> validateMessageContext(message.getContext())
                        .andThen(Completable.defer(() -> {
                            HeadersInternalRequestHeaderV2 header = message.getContext().getHeaders();
                            ContextLogger logger =
                                    Utils.createLogger(header, ExternalMessageClient.class, moduleContext);
                            MessageClientRxImpl client = new MessageClientRxImpl(logger, header, moduleContext, vertx,
                                    null, mpfContextReqsCarrier);
                            return client.sendMessageUnsafe(message);
                        })))
                .onErrorResumeNext(err -> Completable.error(new MPFBadRequestException("Failed to send message", err)));
    }

    /**
     * Send a message object contained/referenced by an outboundMpfMessage payload, bypassing schema validation.
     *
     * @param outboundMpfMessage OutboundMpfMessage payload containing message object to send
     * @param dnpContextRx       DNP Context, to read message file from s3 and send event to retrieve payload schema
     * @param getAuthzToken      Function to get single of authz token for given message context headers
     * @return Completable
     */
    @Override
    public Completable sendMessageUnsafe(ForwardingOutboundMpfMessageV1 outboundMpfMessage,
                                         DnpContextRx dnpContextRx,
                                         Function<HeadersInternalRequestHeaderV2, Single<String>> getAuthzToken) {
        return validateOutboundMpfMessage(outboundMpfMessage)
                .andThen(Single.defer(() -> getMessageFileJsonFromOutboundMpfMessage(dnpContextRx, outboundMpfMessage)))
                .flatMap(messageFileJson -> decodeAndUpdateMessage(messageFileJson, getAuthzToken))
                .flatMapCompletable(message -> sendMessageUnsafeBase(message, dnpContextRx.transport().events()))
                .doOnError(err -> dnpContextRx.log().error("Failed to send message", err));
    }

    /**
     * Validate that presignedS3Message or appS3Message is populated on the outboundMpfMessage with the message to send.
     *
     * @param outboundMpfMessageV1 OutboundMpfMessage object to validate
     * @return Completable indicating success of validation
     */
    private Completable validateOutboundMpfMessage(ForwardingOutboundMpfMessageV1 outboundMpfMessageV1) {
        return Single.fromCallable(() -> Objects.isNull(outboundMpfMessageV1)
                        || Objects.isNull(outboundMpfMessageV1.getData()))
                .flatMapCompletable(dataFieldIsNotProvided -> {
                    Completable validationResult = Completable.complete();
                    if (dataFieldIsNotProvided) {
                        validationResult = Completable.error(new IllegalArgumentException(INVALID_NULL_OUTBOUND_DATA));
                    } else if (StringUtils.isBlank(outboundMpfMessageV1.getData().getPresignedS3MessageFile())
                            && StringUtils.isBlank(outboundMpfMessageV1.getData().getAppS3Message())) {
                        validationResult =
                                Completable.error(new IllegalArgumentException(INVALID_BLANK_OUTBOUND_FIELDS));
                    }
                    return validationResult;
                });
    }

    /**
     * If presignedS3MessageFile is provided, retrieves the message file on S3, otherwise will use the appS3Message.
     * If there is a failure getting the pre-signed object, will return a retry-able error.
     *
     * @param dnpContextRx       DNP Context, to read message file from s3 if presignedS3MessageFile is present
     * @param outboundMpfMessage Payload either containing the encoded message file or a pre-signed url referencing it
     * @return Single of json-encoded message file corresponding to the outboundMpfMessage payload.
     */
    private Single<String> getMessageFileJsonFromOutboundMpfMessage(DnpContextRx dnpContextRx,
                                                                    ForwardingOutboundMpfMessageV1 outboundMpfMessage) {
        return Single.fromCallable(() -> StringUtils.isBlank(outboundMpfMessage.getData().getPresignedS3MessageFile()))
                .flatMap(presignedS3MessageFileIsBlank -> {
                    if (presignedS3MessageFileIsBlank) {
                        return Single.just(outboundMpfMessage.getData().getAppS3Message());
                    } else {
                        Timer.Sample sample = Timer.start();
                        return dnpContextRx.worldview().s3().getPresignedObjectBytes(
                                outboundMpfMessage.getData().getPresignedS3MessageFile())
                                .doOnEvent((ign, ex) -> sample.stop(presignedS3MessageTimer))
                                .map(bytes -> new String(bytes, StandardCharsets.UTF_8))
                                .onErrorResumeNext(err -> {
                                    String sanitizedMessage = sanitizeMessage(err.getMessage(),
                                            outboundMpfMessage.getData().getPresignedS3MessageFile());
                                    Throwable sanitized = recreateWithSanitizedMessage(err, sanitizedMessage);
                                    return Single.error(new RetryableException(
                                            "Failed to access presignedS3MessageFile", sanitized));
                                });
                    }
                });
    }

    /**
     * Decode the messageFileJson and update the authz token using the return from the given function.
     *
     * @param messageFileJson Json-encoded message object to decode
     * @param getAuthzToken   Function to get authz token for outgoing message given message context headers
     * @return Message, updated with authz token returned from given getAuthzToken function.
     */
    private Single<Message> decodeAndUpdateMessage(String messageFileJson,
                                                   Function<HeadersInternalRequestHeaderV2, Single<String>>
                                                           getAuthzToken) {
        return Json.decodeValueRelaxed(messageFileJson, Message.class).toSingle()
                .flatMap(decodedMessage -> validateMessageContext(decodedMessage.getContext())
                        .andThen(Completable.defer(() ->
                                getAuthzToken.apply(decodedMessage.getContext().getHeaders())
                                        .flatMapCompletable(newAuthzToken -> Completable.fromAction(() ->
                                                decodedMessage.getContext().getHeaders().getContext()
                                                        .setAuthzToken(newAuthzToken)))))
                        .toSingleDefault(decodedMessage));
    }

    /**
     * Send a message object with large payload support, bypassing schema validation.
     *
     * @param message       Message object to send
     * @param eventClientRx Used to make event call to retrieve the payload schema
     * @return Completable
     */
    private Completable sendMessageUnsafeBase(Message message, EventClientRx eventClientRx) {
        return Single.fromCallable(() -> message.getContext().getHeaders())
                .flatMapCompletable(header -> {
                    ContextLogger logger = Utils.createLogger(header, ExternalMessageClient.class, moduleContext);
                    MessageClientRxImpl client = new MessageClientRxImpl(logger, header, moduleContext, vertx,
                            null, mpfContextReqsCarrier);
                    return client.sendMessageUnsafe(message, eventClientRx);
                });
    }

    /**
     * Validate that required fields of the message context are present.
     *
     * @param messageContext message context to validate
     * @return Completable
     */
    private Completable validateMessageContext(MessageContext messageContext) {
        if (Objects.isNull(messageContext)) {
            return Completable.error(new MPFBadRequestException("Message context is null"));
        }
        if (Objects.isNull(messageContext.getHeaders())) {
            return Completable.error(new MPFBadRequestException("Message context.headers is null"));
        }
        if (Objects.isNull(messageContext.getHeaders().getContext())) {
            return Completable.error(new MPFBadRequestException("Message context.headers.context is null"));
        }
        if (Objects.isNull(messageContext.getPublishingOwnerId(messageContext.getHeaders().getContextualOwner()))
                || Objects.isNull(messageContext.getHeaders().getDataspace())) {
            return Completable.error(new MPFBadRequestException("Message context dataspace or "
                    + "publishing owner id and contextual owner id is null"));
        }
        return Completable.complete();
    }

    @Override
    public Completable publishDataMeshFactUnsafe(HeadersInternalRequestHeaderV2 header,
                                                 FactGeneratorUtils.FactGenerator factGenerator,
                                                 String messageType) {
        return Single.fromCallable(() -> {
            ContextLogger logger = Utils.createLogger(header, ExternalMessageClient.class, moduleContext);
            JsonNode deltaCalculator = DeltaCalculator.calculateDelta(
                    Json.IMPL.getMapper().readTree(factGenerator.getOriginalPayload()),
                    Json.IMPL.getMapper().readTree(factGenerator.getUpdatedPayload())
            );
            FactGenerator factGeneratorObject = FactGenerator.builder(logger)
                    .withOnBehalfOfApplication(factGenerator.getOnBehalfOfApplication())
                    .withObjectId(factGenerator.getObjectId())
                    .withObjectSchemaName(factGenerator.getBusinessObjectName())
                    .withObjectSchemaVersion(factGenerator.getBusinessObjectVersion())
                    .withAction(FactGenerator.Action.valueOf(factGenerator.getFactGeneratorAction()))
                    .withModifiedData(deltaCalculator.toString())
                    .withUpdatedData(factGenerator.getUpdatedPayload())
                    .withReasonForChange(factGenerator.getReasonForChange())
                    .build();
            //ToDo : Transition to DatameshPipelineManagerDataMeshFactV2
            // and set isAudited once lib-admin-utils changes are done
            return Pair.of(factGeneratorObject.generateDataMeshFactMessage(), logger);
        }).flatMapCompletable(dataMeshFactMessageLoggerPair ->
                Json.encode(dataMeshFactMessageLoggerPair.getLeft()).toSingle()
                        .flatMapCompletable(encodedPayload -> {
                            var client = new MessageClientRxImpl(dataMeshFactMessageLoggerPair.getRight(), header,
                                    moduleContext, vertx, null, mpfContextReqsCarrier);
                            return client.publishFactBaseUnsafe(messageType, encodedPayload);
                        }));
    }

    /**
     * Publish a timer fact.
     *
     * @param timerFactHolder - Fact info
     * @return Completable
     */
    @Override
    public Completable timerPublishFact(TimerFactHolder timerFactHolder) {
        return getMessageClient(timerFactHolder)
                .flatMapCompletable(messageClient -> messageClient.timerPublishFact(timerFactHolder));
    }

    /**
     * Publish a timer request.
     *
     * @param timerRequestHolder - Request info
     * @return Completable
     */
    @Override
    public Completable timerPublishRequest(TimerRequestHolder timerRequestHolder) {
        return getMessageClient(timerRequestHolder)
                .flatMapCompletable(messageClient -> messageClient.timerPublishRequest(timerRequestHolder));
    }

    /**
     * Publish a timer request or response.
     *
     * @param timerRequestHolder - Request info
     * @return Completable
     */
    @Override
    public Completable timerPublishRequestOrResponse(TimerRequestHolder timerRequestHolder) {
        return getMessageClient(timerRequestHolder)
                .flatMapCompletable(messageClient -> messageClient.timerPublishRequestOrResponse(timerRequestHolder));
    }

    /**
     * Takes in a list of message processing IDs to mark the state of those messages as POISON
     *
     * @param dnpContextRx DNP Context
     * @param messageProcessingIdOwnerIdPairs - List of message processing IDs and owner ID pairs
     * @param skipMessageTypeCheck - Indicates whether we should skip checking if a message is a request or response
     * @return List of pairs of message processing IDs and error messages (Will be present only if there was a failure)
     */
    public Single<List<Pair<String, String>>> markMessagesAsPoison(
            DnpContextRx dnpContextRx,
            List<MessageProcessingIdOwnerIdTypeDefinition> messageProcessingIdOwnerIdPairs,
            boolean skipMessageTypeCheck
    ) {
        MessageClientRxImpl client = (MessageClientRxImpl) dnpContextRx.transport().messages();

        if (!skipMessageTypeCheck) {
            for (MessageProcessingIdOwnerIdTypeDefinition pair : messageProcessingIdOwnerIdPairs) {
                String ownerId = pair.getOwnerId();
                if (StringUtils.isEmpty(ownerId)) {
                    return Single.error(new BadRequestException("If skipMessageTypeCheck is false, "
                            + "then ownerId needs to be provided"));
                }
            }
        }

        return Observable.fromIterable(messageProcessingIdOwnerIdPairs)
                .flatMapSingle(messageProcessingIdOwnerIdPair -> getResolvedMessageProcessingIds(
                        client, messageProcessingIdOwnerIdPair, skipMessageTypeCheck, dnpContextRx))
                .flatMapSingle(pair -> {
                    String resolvedMessageProcessingId = pair.getLeft();
                    String errorMessage = pair.getRight();

                    // If decoding already failed, skip setting poison
                    if (!StringUtils.isEmpty(errorMessage)) {
                        return Single.just(Pair.of(resolvedMessageProcessingId, errorMessage));
                    }

                    return client.setMessageStateInMemcachedByMessageProcessingId(
                                    resolvedMessageProcessingId, MPFMessageState.POISON)
                            .andThen(Single.just(Pair.of(resolvedMessageProcessingId, "")))
                            .onErrorResumeNext(throwable -> {
                                dnpContextRx.log().error(
                                        String.format("Failed to mark message as poison for processing ID: %s",
                                                resolvedMessageProcessingId),
                                        throwable);

                                // Continue with next
                                return Single.just(Pair.of(resolvedMessageProcessingId, throwable.getMessage()));
                            });
                })
                .toList();
    }

    /**
     * Returns the resolved message processing ID and also returns the error message upon failure
     *
     * @param client Message Client
     * @param messageProcessingIdOwnerIdPair - Message processing IDs and Owner ID pair
     * @param skipMessageTypeCheck - Indicates whether we should skip checking if a message is a request or response
     * @param dnpContextRx DNP Context
     * @return List of pairs of message processing IDs and error messages (Will be present only if there was a failure)
     */
    public Single<Pair<String, String>> getResolvedMessageProcessingIds(
            MessageClientRxImpl client,
            MessageProcessingIdOwnerIdTypeDefinition messageProcessingIdOwnerIdPair,
            boolean skipMessageTypeCheck,
            DnpContextRx dnpContextRx
    ) {
        String messageProcessingId = messageProcessingIdOwnerIdPair.getMessageProcessingId();

        if (skipMessageTypeCheck) {
            return Single.just(Pair.of(messageProcessingId, ""));
        }

        String ownerId = messageProcessingIdOwnerIdPair.getOwnerId();
        String dataSpace = dnpContextRx.headers().event().dataSpace();
        String messageFileKey = MPFS3Client.generateKeyV2(
                messageProcessingId, ownerId, dataSpace);

        return client.getDecodedMessageFile(messageFileKey)
                .map(message -> {
                    boolean isResponse = RequestMessageUtils.isResponseOrErrorMessageClass(
                            message.getMessageClass());
                    String resolvedId =  isResponse ? message.getParentProcessingId() : messageProcessingId;
                    return Pair.of(resolvedId, "");
                })
                .onErrorResumeNext(throwable -> {
                    dnpContextRx.log().error(
                            String.format("Failed to decode message for processing ID: %s",
                                    messageProcessingId),
                            throwable);
                    return Single.just(Pair.of(messageProcessingId, throwable.getMessage()));
                });
    }



    @Override
    public MPFVersion getMpfVersion() {
        return context.transport().messages().getMpfVersion();
    }

    private Maybe<DnpContextRx> createContext() {
        JsonObject configMapAsJsonObject = JsonObject.of(moduleContext.getConfigMap());
        return DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                .withVertx(vertx)
                .withConfig(configMapAsJsonObject)
                .withLogger(defaultLogger)
                .withHeader(createStartupHeaders(configMapAsJsonObject))
                .withModuleContext(moduleContext)
                .withPrefixLookupManager(mpfContextReqsCarrier.getPrefixLookupManager())
                .withPolicyVerifier(mpfContextReqsCarrier.getPolicyVerifier())
                .withVaultKeyLoader(mpfContextReqsCarrier.getVaultKeyLoader())
                .withMemcachedClientDelegateMap(Maps.newConcurrentMap())
                .withApplicationCoordinator(new ExternalApplicationCoordinator())
                .buildRx()
                .map(DnpContextRx.class::cast);
    }

    private HeadersInternalRequestHeaderV2 createStartupHeaders(JsonObject configMapAsJsonObject) {
        String ownerId = configMapAsJsonObject.getString("initialOwner");
        var headerContext = new HeaderContextV2()
                .withAppName(moduleContext.getApplicationName())
                .withOwnerId(ownerId)
                .withAuthzToken("");
        return new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withLicensePlate(defaultLogger.getLicensePlate())
                .withContextualOwner(ownerId)
                .withStack(CallStackUtils.buildCallStackStartup(moduleContext, defaultLogger))
                .withDataspace(configMapAsJsonObject.getString("initialOutboundDataSpace"));
    }

    private Single<MessageClientRxImpl> getMessageClient(TimerFactHolder timerFactHolder) {
        return verifyAuthzTokenIfExpired(timerFactHolder)
                .map(ignore -> timerFactHolder.getMessageClient())
                .map(MessageClientRxImpl.class::cast);
    }

    Single<TLAuthzTokenClient> verifyAuthzTokenIfExpired(TimerFactHolder timerFactHolder) {
        /* validates authZ token from timerFactHolder and throws exception if not valid or expired,
        this is very important step/validation to do before timer message actually gets published to kafka. */
        return Single.fromCallable(()
                        -> defaultLogger.getLicensePlate() + "-mpf-timer-" + timerFactHolder.getLicensePlate())
                .map(lp -> new HeadersInternalRequestHeaderV2()
                        .withDataspace(GlobalConstants.STARTUP_DATASPACE)
                        .withLicensePlate(lp)
                        .withContextualOwner(timerFactHolder.getContextualOwner())
                        .withContext(new HeaderContextV2()
                                .withOwnerId(timerFactHolder.getOwnerId())
                                .withAuthzToken(timerFactHolder.getAuthzToken())))
                .flatMap(originalHeader ->
                        TLAuthzTokenFactory.getInstance().getTokenClient(
                                        DnpContextBuilder.ofType(DnpContextBuilder.BuilderType.RX)
                                                .withVertx(vertx)
                                                .withLogger(defaultLogger)
                                                .withModuleContext(moduleContext)
                                                .withHeader(originalHeader)
                                                .withVaultKeyLoader(mpfContextReqsCarrier.getVaultKeyLoader())
                                                .withPrefixLookupManager(mpfContextReqsCarrier.getPrefixLookupManager())
                                                .withPolicyVerifier(mpfContextReqsCarrier.getPolicyVerifier()))
                                .flatMap(tokenClient -> {
                                    if (Strings.CS.equals(timerFactHolder.getAuthzToken(),
                                            originalHeader.getContext().getAuthzToken())) {
                                        return Single.just(tokenClient);
                                    }
                                    // We cannot update the TimerFactHolder with the refreshed token.
                                    // So for now throwing the exception to inform the sender of the timerFactHolder
                                    return Single.error(new TokenValidationException(
                                            TokenValidationException.Reason.AUTHORIZATION_TOKEN_EXPIRED,
                                            new IllegalArgumentException("Token is expired"))
                                    );
                                })
                );
    }

    static class ExternalApplicationCoordinator implements ApplicationCoordinator {
        @Override
        public <T> Single<T> executeEntity(ApplicationEntity<T> entity,
                                           DnpGuestContext dnpContext,
                                           long timeoutMs,
                                           String functionName,
                                           Object... functionArgs) {
            return Single.error(new NotImplementedException());
        }

        @Override
        public <T> Single<String> executeEntityUndecoded(ApplicationEntity<T> entity,
                                                         DnpGuestContext dnpContext,
                                                         long timeoutMs,
                                                         String functionName,
                                                         Object... functionArgs) {
            return Single.error(new NotImplementedException());
        }

        @Override
        public Completable executeNOOP(ApplicationEntity<?> entity, DnpGuestContext dnpContext) {
            return Completable.error(new NotImplementedException());
        }

        @Override
        public Completable verifySource(PolyglotSource source) {
            return Completable.error(new NotImplementedException());
        }

        @Override
        public void close() {
            // Do nothing
        }
    }
}
