package com.tracelink.dnp.sdk.mpf;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.TimerFactHolder;
import com.tracelink.dnp.adminutils.TimerRequestHolder;
import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.mpf.AdminMessageOptions;
import com.tracelink.dnp.adminutils.mpf.ExternalMessageClient;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.exceptions.MPFRetryableException;
import com.tracelink.dnp.api.messages.MPFVersion;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.pojos.forwarding.outboundmpfmessagev1.ForwardingOutboundMpfMessageV1;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.config.KernelConfigMonitor;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.transport.EventClientHolder;
import com.tracelink.dnp.sdk.context.transport.MessageClientImpl;
import com.tracelink.dnp.sdk.context.transport.rx.MessageClientRxImpl;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageContext;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.smclient.rx.VaultKeyLoaderFactory;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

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

    ExternalMessageClientImpl() {
        Map<String, Object> moduleConfigMap = Map.of(
                "initialOwner", GlobalConstants.PROMETHEUS_OWNER_ID,
                "initialOutboundDataSpace", GlobalConstants.STARTUP_DATASPACE,
                GlobalConstants.DISABLE_SOLUTION_ID_LOOKUP_KEY, true);

        this.vertx = VertxUtils.getInstance().getVertx().orElseGet(Vertx::vertx);
        this.moduleContext = ModuleContext.builder()
                .withConfigMap(moduleConfigMap)
                .withModuleClassLoader(this.getClass().getClassLoader())
                .withKernelConfiguration(KernelConfigMonitor.getCurrentConfig())
                .withAppName(DNP_RUNTIME_APP_NAME)
                .withModuleName(String.join(".", DNP_RUNTIME_APP_NAME, DNP_RUNTIME_MODULE_NAME))
                .build();
        this.defaultLogger = Utils.createStartUpLogger(getClass(), moduleContext);
    }

    Single<ExternalMessageClient> initialize() {
        mpfContextReqsCarrier = new MPFContextReqsCarrier(
                VaultKeyLoaderFactory.getVaultKeyLoader().orElse(null),
                PrefixLookupManagerVertex.build(vertx, defaultLogger, moduleContext.getConfigMap()),
                new PolicyVerifier(vertx),
                name -> null);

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
     * Publish a fact with admin message options, bypassing schema validation.
     * This fact will not have large payload support, meaning no URLs will be replaced
     *
     * @param header         - Internal request header
     * @param messageType    - Message type
     * @param payload        - Message payload in JSON form
     * @param messageOptions - Admin message options
     * @return Completable
     */
    @Override
    public Completable publishFactUnsafe(HeadersInternalRequestHeaderV2 header, String messageType, TLObject payload,
                                         AdminMessageOptions messageOptions) {
        ContextLogger logger = Utils.createLogger(header, ExternalMessageClient.class, moduleContext);
        var client = new MessageClientRxImpl(logger, header, moduleContext, vertx, null,
                mpfContextReqsCarrier);
        return client.publishFactAdminBase(messageType, payload, populateAdminMessageOptionDefaults(messageOptions),
                false, new EventClientHolder());
    }

    /**
     * Publish a fact with large payload support and admin message options, bypassing schema validation.
     *
     * @param header         - Internal request header
     * @param messageType    - Message type
     * @param payload        - Message payload in JSON form
     * @param messageOptions - Admin message options
     * @param eventClient    - Used to make event call to retrieve the payload schema
     * @return Completable
     */
    @Override
    public Completable publishFactUnsafe(HeadersInternalRequestHeaderV2 header, String messageType, TLObject payload,
                                         AdminMessageOptions messageOptions, EventClientRx eventClient) {
        ContextLogger logger = Utils.createLogger(header, ExternalMessageClient.class, moduleContext);
        var client = new MessageClientRxImpl(logger, header, moduleContext, vertx, null,
                mpfContextReqsCarrier);
        return client.publishFactAdminBase(messageType, payload, populateAdminMessageOptionDefaults(messageOptions),
                false, new EventClientHolder(eventClient));
    }

    /**
     * Publish a fact with large payload support, bypassing schema validation.
     *
     * @param dnpContextRx   - DNP Context Rx
     * @param messageType    - Message type
     * @param payload        - Message payload in JSON form
     * @param messageOptions - message options with destination region for message
     * @return Completable
     */
    @Override
    public Completable publishFact(DnpContextRx dnpContextRx,
                                   String messageType,
                                   TLObject payload,
                                   AdminMessageOptions messageOptions) {
        return ((MessageClientRxImpl) dnpContextRx.transport().messages())
                .publishFactAdminBase(messageType, payload, populateAdminMessageOptionDefaults(messageOptions),
                        true, new EventClientHolder(dnpContextRx))
                .doOnError(err -> dnpContextRx.log().error("Failed to publish fact with admin message options", err));
    }

    /**
     * Publish a fact with large payload support, bypassing schema validation.
     *
     * @param dnpContext     - DNP Context
     * @param messageType    - Message type
     * @param payload        - Message payload in JSON form
     * @param messageOptions - message options with destination region for message
     * @return Try that indicates success or failure of the operation
     */
    @Override
    public Try<Void> publishFact(DnpContext dnpContext,
                                 String messageType,
                                 TLObject payload,
                                 AdminMessageOptions messageOptions) {
        return ScheduledRxUtils.tryFromCompletable(((MessageClientImpl) dnpContext.transport().messages())
                .publishFactAdminBase(messageType, payload, populateAdminMessageOptionDefaults(messageOptions),
                        true, new EventClientHolder(dnpContext)))
                .onFailure(err -> dnpContext.log().error("Failed to publish fact with admin message options", err));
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
     * Send a request with admin message options, bypassing schema validation.
     * This request will not have large payload support, meaning no URLs will be replaced
     *
     * @param header         - Internal request header
     * @param messageType    - Message type
     * @param messageService - Message service
     * @param payload        - Message payload
     * @param messageOptions - Admin message options
     * @return Completable
     */
    @Override
    public Completable sendRequestUnsafe(HeadersInternalRequestHeaderV2 header, String messageType,
                                         String messageService, TLObject payload, AdminMessageOptions messageOptions) {
        ContextLogger logger = Utils.createLogger(header, ExternalMessageClient.class, moduleContext);
        var client = new MessageClientRxImpl(logger, header, moduleContext, vertx, null,
                mpfContextReqsCarrier);
        return client.sendRequestAdminBase(messageType, messageService, payload,
                populateAdminMessageOptionDefaults(messageOptions), false, new EventClientHolder());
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
                populateAdminMessageOptionDefaults(messageOptions), false, new EventClientHolder(eventClient));
    }

    /**
     * Send a request message with admin message options
     *
     * @param dnpContextRx   - DNP Context rx
     * @param messageType    - Message type
     * @param messageService - Message service
     * @param payload        - Message payload
     * @param messageOptions - Admin Message options
     * @return Completable
     */
    public Completable sendRequest(DnpContextRx dnpContextRx, String messageType, String messageService,
                                   TLObject payload, AdminMessageOptions messageOptions) {
        return ((MessageClientRxImpl) dnpContextRx.transport().messages())
                .sendRequestAdminBase(messageType, messageService, payload,
                        populateAdminMessageOptionDefaults(messageOptions), true, new EventClientHolder(dnpContextRx))
                .doOnError(err -> dnpContextRx.log().error("Failed to send request with admin message options", err));
    }

    /**
     * Send a request message with admin message options
     *
     * @param dnpContext     - DNP Context
     * @param messageType    - Message type
     * @param messageService - Message service
     * @param payload        - Message payload
     * @param messageOptions - Admin Message options
     * @return Try that indicates success or failure of the operation
     */
    public Try<Void> sendRequest(DnpContext dnpContext, String messageType, String messageService,
                                 TLObject payload, AdminMessageOptions messageOptions) {
        return ScheduledRxUtils.tryFromCompletable(((MessageClientImpl) dnpContext.transport().messages())
                .sendRequestAdminBase(messageType, messageService, payload,
                        populateAdminMessageOptionDefaults(messageOptions), true, new EventClientHolder(dnpContext)))
                .onFailure(err -> dnpContext.log().error("Failed to send request with admin message options", err));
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
     * @param dnpContextRx       DNP Context, to read message file from s3 and send event to retrieve payload schema
     * @param outboundMpfMessage OutboundMpfMessage payload containing message object to send
     * @param getAuthzToken      Function to get authz token for outgoing message given message context headers
     * @return Completable
     */
    @Override
    public Completable sendMessageUnsafe(DnpContextRx dnpContextRx,
                                         ForwardingOutboundMpfMessageV1 outboundMpfMessage,
                                         Function<HeadersInternalRequestHeaderV2, String> getAuthzToken) {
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
                .flatMap(presignedS3MessageFileIsBlank -> presignedS3MessageFileIsBlank
                        ? Single.just(outboundMpfMessage.getData().getAppS3Message())
                        : dnpContextRx.worldview().s3()
                        .getPresignedObjectBytes(outboundMpfMessage.getData().getPresignedS3MessageFile())
                        .map(bytes -> new String(bytes, StandardCharsets.UTF_8))
                        .onErrorResumeNext(err -> Single.error(
                                new MPFRetryableException("Failed to access presignedS3MessageFile").initCause(err))))
                        .flatMap(presignedMessageContents -> {
                            Single<String> messageFileJson;
                            if (presignedMessageContents.contains(EXPIRED_URL_CONTENTS)) {
                                messageFileJson = Single.error(
                                        new MPFRetryableException("Request for presignedS3MessageFile has expired"));
                            } else {
                                messageFileJson = Single.just(presignedMessageContents);
                            }
                            return messageFileJson;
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
                                                   Function<HeadersInternalRequestHeaderV2, String> getAuthzToken) {
        return Json.decodeValueRelaxed(messageFileJson, Message.class).toSingle()
                .flatMap(decodedMessage -> validateMessageContext(decodedMessage.getContext())
                        .andThen(Completable.defer(() -> Completable.fromAction(() ->
                                decodedMessage.getContext().getHeaders().getContext().setAuthzToken(
                                        getAuthzToken.apply(decodedMessage.getContext().getHeaders())))))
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

    /**
     * Publish a timer fact.
     *
     * @param timerFactHolder - Fact info
     * @return Completable
     */
    @Override
    public Completable timerPublishFact(TimerFactHolder timerFactHolder) {
        return getMessageClient(timerFactHolder).timerPublishFact(timerFactHolder);
    }

    /**
     * Publish a timer request.
     *
     * @param timerRequestHolder - Request info
     * @return Completable
     */
    @Override
    public Completable timerPublishRequest(TimerRequestHolder timerRequestHolder) {
        return getMessageClient(timerRequestHolder).timerPublishRequest(timerRequestHolder);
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
                .withJsContextPoolSupplier(mpfContextReqsCarrier.getPoolSupplier())
                .buildRx()
                .map(DnpContextRx.class::cast);
    }

    private HeadersInternalRequestHeaderV2 createStartupHeaders(JsonObject configMapAsJsonObject) {
        String ownerId = configMapAsJsonObject.getString("initialOwner");
        var headerContext = new HeaderContextV2()
                .withAppName(moduleContext.getAppName())
                .withOwnerId(ownerId)
                .withAuthzToken("");
        return new HeadersInternalRequestHeaderV2()
                .withContext(headerContext)
                .withLicensePlate(defaultLogger.getLicensePlate())
                .withContextualOwner(ownerId)
                .withStack(CallStackUtils.buildCallStackStartup(moduleContext, defaultLogger))
                .withDataspace(configMapAsJsonObject.getString("initialOutboundDataSpace"));
    }

    private MessageClientRxImpl getMessageClient(TimerFactHolder timerFactHolder) {
        return (MessageClientRxImpl) (timerFactHolder).getMessageClient();
    }

    private MessageClientRxImpl getMessageClient(TimerRequestHolder timerRequestHolder) {
        return (MessageClientRxImpl) (timerRequestHolder).getMessageClient();
    }
}
