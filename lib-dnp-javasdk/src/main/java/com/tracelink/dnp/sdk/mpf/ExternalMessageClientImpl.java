package com.tracelink.dnp.sdk.mpf;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.TimerFactHolder;
import com.tracelink.dnp.adminutils.TimerRequestHolder;
import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.adminutils.mpf.AdminMessageOptions;
import com.tracelink.dnp.adminutils.mpf.ExternalMessageClient;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.exceptions.MPFBadRequestException;
import com.tracelink.dnp.api.messages.MPFVersion;
import com.tracelink.dnp.api.messages.v2.payload.MessageOptions;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.MPFContextReqsCarrier;
import com.tracelink.dnp.sdk.authzclient.opa.PolicyVerifier;
import com.tracelink.dnp.sdk.config.KernelConfigMonitor;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.transport.rx.MessageClientRxImpl;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.sdk.mpf.message.v2.MessageContext;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.smclient.rx.VaultKeyLoaderFactory;
import com.tracelink.dnp.sdk.utils.CallStackUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;

import java.util.Map;
import java.util.Objects;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.DNP_RUNTIME_APP_NAME;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.DNP_RUNTIME_MODULE_NAME;

public class ExternalMessageClientImpl implements ExternalMessageClient {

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
     * Publish a fact with large payload support, bypassing schema validation.
     *
     * @param header      - Internal request header
     * @param messageType - Message type
     * @param payload     - Message payload in JSON form
     * @param eventClient - Used to make event call to retrieve the payload schema
     * @param messageOptions - message options with destination region for message
     * @return Completable
     */
    @Override
    public Completable publishFactMultiRegion(HeadersInternalRequestHeaderV2 header,
                                         String messageType,
                                         String payload,
                                         EventClientRx eventClient, AdminMessageOptions messageOptions) {
        ContextLogger logger = Utils.createLogger(header, ExternalMessageClient.class, moduleContext);
        var client = new MessageClientRxImpl(logger, header, moduleContext, vertx, null,
                mpfContextReqsCarrier);
        return client.publishFactBaseMultiRegion(messageType, payload, eventClient, messageOptions);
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
     * Send a Multi-Region request with large payload support, bypassing schema validation.
     *
     * @param header         - Internal request header
     * @param messageType    - Message type
     * @param messageService - Message service
     * @param payload        - Message payload
     * @param messageOptions - Admin Message options
     * @param eventClient    - Used to make event call to retrieve the payload schema
     * @return Completable
     */
    @Override
    public Completable sendRequestMultiRegion(HeadersInternalRequestHeaderV2 header, String messageType,
                                       String messageService, TLObject payload,
                                       AdminMessageOptions messageOptions,
                                       EventClientRx eventClient) {
        ContextLogger logger = Utils.createLogger(header, ExternalMessageClient.class, moduleContext);
        var client = new MessageClientRxImpl(logger, header, moduleContext, vertx, null,
                mpfContextReqsCarrier);
        return client.sendRequestUnsafe(messageType, messageService, payload, messageOptions, eventClient);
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
