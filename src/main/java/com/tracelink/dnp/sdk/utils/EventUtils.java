package com.tracelink.dnp.sdk.utils;

import com.github.jknack.handlebars.internal.text.StringEscapeUtils;
import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.networknt.schema.JsonSchemaException;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.EventHeaders;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.database.Database;
import com.tracelink.dnp.api.exceptions.HandlerErrorCode;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.externalrequestheaderv1.HeadersExternalRequestHeaderV1;
import com.tracelink.dnp.pojos.headers.externalresponseheaderv1.HeadersExternalResponseHeaderV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.authzclient.TLAuthzClient;
import com.tracelink.dnp.sdk.authzclient.token.TLAuthzTokenFactory;
import com.tracelink.dnp.sdk.awsclient.TLAwsRegistry;
import com.tracelink.dnp.sdk.context.ApplicationContext;
import com.tracelink.dnp.sdk.context.DefaultClients;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.solution.SolutionClientImpl;
import com.tracelink.dnp.sdk.context.solution.SolutionIdCache;
import com.tracelink.dnp.sdk.context.translate.TranslateClientImpl;
import com.tracelink.dnp.sdk.context.transport.rx.EventClientRxImpl;
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.events.client.TLEventClient;
import com.tracelink.dnp.sdk.exceptions.DnpContextInitializationException;
import com.tracelink.dnp.sdk.health.check.ApplicationHealthCheck;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.smclient.rx.SMClientRxFactory;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.wv.common.model.tcp.DbConfig;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.MaybeSource;
import io.reactivex.Single;
import io.reactivex.functions.Function;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;

import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Arrays;
import java.util.Date;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.DISABLE_SOLUTION_ID_LOOKUP_KEY;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.SOLUTION_ID_KEY;
import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.apache.commons.lang3.StringUtils.defaultIfEmpty;

public class EventUtils {

    public static final String VERTX_EVENT_BUS_HEADER_KEY = "headerJson";
    public static final String HEADER_MESSAGE_TYPE_KEY = "inputMessageType";
    private static final String FROM_METHOD_DELIMITER = ":";
    private static final String FORWARD_EVENT_PREFIX = "forward-event-";
    private static final String ENVIRONMENT = EnvironmentUtils.getNamespace();
    private final Pattern pattern = Pattern
            .compile("(i18n\\.(solution|app)\\.)([a-zA-Z0-9-_]+\\.)*?(i18n)", Pattern.MULTILINE);
    private final Vertx vertx;
    private final ContextLogger defaultLogger;
    private final DnpContextBuilder builder;
    private final JsonSchemaManager schemaManager;

    /**
     * Constructor
     *
     * @param builder - The context builder
     */
    public EventUtils(DnpContextBuilder builder) {
        this.vertx = builder.getVertx();
        this.defaultLogger = builder.getLogger();
        this.builder = builder;
        this.schemaManager = JsonSchemaManager.getInstance(builder.getModuleContext());
    }

    /**
     * Constructor
     *
     * @param builder - The context builder
     * @param logger  - override logger
     */
    public EventUtils(DnpContextBuilder builder, ContextLogger logger) {
        this.vertx = builder.getVertx();
        this.defaultLogger = logger;
        this.builder = builder;
        this.schemaManager = JsonSchemaManager.getInstance(builder.getModuleContext());
    }

    /**
     * Function for creating the headers
     *
     * @param topic          - existing topic
     * @param existingHeader - existing header to build new header from
     * @return Internal header
     */
    @Deprecated
    public HeadersInternalRequestHeaderV2 createHeaderV2(EventHeaders existingHeader, String topic) {
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2();
        HeaderContextV2 contextV2 = new HeaderContextV2();
        // TODO Discussion to be done on handling the AUTHZ Token
        contextV2.withAuthzToken("Authz")
                .withEventId(uuid())
                .withOwnerId(existingHeader.ownerId())
                .withPublisher(existingHeader.publisher())
                .withTimestamp(new Date().getTime());

        header.withEventName(topic)
                .withDataspace(existingHeader.dataspace())
                .withContext(contextV2)
                .withLicensePlate(existingHeader.licensePlate())
                .withLocalizationCode(existingHeader.localizationCode())
                .withFromMethod(createFromMethod(existingHeader.appName(), existingHeader.eventTopic()))
                .withIsMock(false);

        return header;
    }

    /**
     * Function for creating the headers
     *
     * @param topic          - existing topic
     * @param appName        - Name of app to send message
     * @param existingHeader - existing header to build new header from
     * @return Internal header
     */
    public HeadersInternalRequestHeaderV2 createHeaderV2(HeadersInternalRequestHeaderV2 existingHeader,
                                                         String appName, String topic) {
        String authz = defaultIfEmpty(existingHeader.getContext().getAuthzToken(), "Authz");
        String fromEvent = defaultIfEmpty(existingHeader.getEventName(),
                defaultIfEmpty((String) existingHeader.getAdditionalProperties().get(HEADER_MESSAGE_TYPE_KEY),
                        "none"));

        return Json.convertValue(existingHeader, HeadersInternalRequestHeaderV2.class)
                .onSuccess(hdr -> {
                    // TODO Discussion to be done on handling the AUTHZ Token
                    hdr.getContext()
                            .withAuthzToken(authz)
                            .withEventId(uuid())
                            .withAppName(appName)
                            .withTimestamp(utcNow());

                    hdr.withEventName(topic)
                            .withFromMethod(createFromMethod(appName, fromEvent))
                            .withIsMock(false);
                })
                .getOrElseGet(ex -> {
                    // TODO Discussion to be done on handling the AUTHZ Token
                    HeaderContextV2 contextV2 = new HeaderContextV2()
                            .withAuthzToken(authz)
                            .withEventId(uuid())
                            .withAppName(appName)
                            .withOwnerId(existingHeader.getContext().getOwnerId())
                            .withPublisher(existingHeader.getContext().getPublisher())
                            .withTimestamp(utcNow());

                    return new HeadersInternalRequestHeaderV2()
                            .withEventName(topic)
                            .withCorrelationId(existingHeader.getCorrelationId())
                            .withLicensePlate(existingHeader.getLicensePlate())
                            .withLocalizationCode(existingHeader.getLocalizationCode())
                            .withDataspace(existingHeader.getDataspace())
                            .withFromMethod(createFromMethod(appName, fromEvent))
                            .withStack(existingHeader.getStack())
                            .withSpanId(existingHeader.getSpanId())
                            .withTraceId(existingHeader.getTraceId())
                            .withContextualOwner(existingHeader.getContextualOwner())
                            .withProcessNetworkId(existingHeader.getProcessNetworkId())
                            .withPartnerNetworkNodeId(existingHeader.getPartnerNetworkNodeId())
                            .withBusinessObjectTypeId(existingHeader.getBusinessObjectTypeId())
                            .withContext(contextV2)
                            .withIsMock(false);
                });
    }

    /**
     * Convert external header to internal header
     *
     * @param externalHeader   - External header to convert
     * @param localizationCode - localizationCode to set in header
     * @param licensePlate     - License plate for request
     * @param authzToken       - authorization token for request
     * @param fromMethod       - function from which request originates
     * @return headers - internal headers
     */
    public HeadersInternalRequestHeaderV2 convertHeaderExternalToInternalV1(
            HeadersExternalRequestHeaderV1 externalHeader,
            String localizationCode, String licensePlate, String authzToken,
            String fromMethod) {
        // TODO Discussion to be done on handling the AUTHZ Token
        HeaderContextV2 contextV1 = new HeaderContextV2()
                .withAuthzToken(defaultIfEmpty(authzToken, "Authz"))
                .withEventId(uuid())
                .withOwnerId(externalHeader.getOwnerId())
                .withAppName(externalHeader.getAppName())
                .withPublisher(uuid())
                .withTimestamp(utcNow());

        return new HeadersInternalRequestHeaderV2()
                .withEventName(externalHeader.getEventName())
                .withCorrelationId(externalHeader.getCorrelationId())
                .withLicensePlate(licensePlate)
                .withLocalizationCode(localizationCode)
                .withDataspace(externalHeader.getDataspace())
                .withFromMethod(defaultIfEmpty(fromMethod,
                        createFromMethod(externalHeader.getAppName(), externalHeader.getEventName())))
                .withStack(Maps.newHashMap())
                .withProcessNetworkId(externalHeader.getProcessNetworkId())
                .withContext(contextV1)
                .withIsMock(false);
    }

    /**
     * Convert external header to internal header
     *
     * @param externalHeader   - External header to convert
     * @param localizationCode - localizationCode to set in header
     * @param licensePlate     - License plate for request
     * @return headers - internal headers
     */
    public HeadersInternalRequestHeaderV2 convertHeaderExternalToInternalV1(
            HeadersExternalRequestHeaderV1 externalHeader,
            String localizationCode, String licensePlate) {
        return convertHeaderExternalToInternalV1(externalHeader, localizationCode, licensePlate, null,
                null);
    }

    /**
     * Convert internal header to external header
     *
     * @param internalHeader - the internal header to convert
     * @return - external header wrapped by Try
     */
    public Single<HeadersExternalRequestHeaderV1> convertHeaderInternalToExternalV1(
            HeadersInternalRequestHeaderV2 internalHeader) {
        HeadersExternalRequestHeaderV1 externalHeader = new HeadersExternalRequestHeaderV1();

        HeaderContextV2 contextV1 = internalHeader.getContext();

        return getAppName(internalHeader)
                .map(appName -> externalHeader
                        .withAppName(appName)
                        .withCorrelationId(internalHeader.getCorrelationId())
                        .withDataspace(internalHeader.getDataspace())
                        .withEventName(internalHeader.getEventName())
                        .withIsMock(internalHeader.getIsMock())
                        .withOwnerId(contextV1.getOwnerId())
                );
    }


    /**
     * Convert internal header to external header
     *
     * @param internalHeader - Internal header to convert
     * @param errorCode      - ErrorCode
     * @return headers - external headers
     */
    public HeadersExternalResponseHeaderV1 convertHeadersInternalToExternalV1(
            HeadersInternalResponseHeaderV2 internalHeader, String errorCode) {
        HeadersExternalResponseHeaderV1 header = new HeadersExternalResponseHeaderV1();
        String genericMessage = "Internal Server Error";
        if (StringUtils.equals(internalHeader.getErrCode(), HandlerErrorCode._500_INTERNAL_SERVER_ERROR
                .toString()) || StringUtils.equals(internalHeader.getExceptionName(),
                InternalServerErrorException.class.getSimpleName())) {
            internalHeader.setErrMsg(genericMessage);
        }

        String erCode = StringUtils.defaultIfEmpty(internalHeader.getErrCode(),
                StringUtils.defaultIfEmpty(errorCode, HandlerErrorCode._200_OK.toString()));

        header.withEventName(internalHeader.getEventName())
                .withCorrelationId(internalHeader.getCorrelationId())
                .withDataspace(internalHeader.getDataspace())
                .withErrCode(erCode)
                .withExceptionName(internalHeader.getExceptionName())
                .withLicensePlate(internalHeader.getLicensePlate())
                .withIsErr(internalHeader.getIsErr())
                .withOwnerId(internalHeader.getOwnerId())
                .withErrMsg(internalHeader.getErrMsg())
                .withTargetRegionURL(internalHeader.getTargetRegionURL());

        return header;
    }

    /**
     * Create Error response header
     *
     * @param code     - Error code
     * @param errorMsg - Error message
     * @return headers - external headers
     */
    public HeadersExternalResponseHeaderV1 createErrorHeaderV1(int code, String errorMsg) {
        HeadersExternalResponseHeaderV1 header = new HeadersExternalResponseHeaderV1();

        header.withEventName("unknown")
                .withCorrelationId("")
                .withErrCode(Integer.toString(code))
                .withIsErr(true)
                .withOwnerId("")
                .withErrMsg(errorMsg);

        return header;
    }

    /**
     * Create Error response header
     *
     * @param code     - Error code
     * @param errorMsg - Error message
     * @return headers - external headers
     */
    public JsonObject createErrorHeaderV1Json(int code, String errorMsg) {
        var hdr = createErrorHeaderV1(code, errorMsg);
        return JsonObject.mapFrom(hdr)
                .orElseThrow(e -> new NullPointerException("Failed to map from error header to JsonObject"));
    }

    /**
     * get AppName from internal header
     *
     * @param internalHeader - internal header
     * @return - appName wrapped by Try
     */
    public Single<String> getAppName(HeadersInternalRequestHeaderV2 internalHeader) {
        return Single.just(internalHeader.getContext())
                .map(HeaderContextV2::getAppName)
                .onErrorResumeNext(event -> Single.just(internalHeader.getEventName().split(":")[0]))
                .onErrorResumeNext(err -> Single.error(new HttpCodedException(HandlerErrorCode._404_NOT_FOUND,
                        "Invalid topic, doesn't include appName")));
    }

    public JsonSchemaManager getSchemaManager() {
        return this.schemaManager;
    }

    /**
     * Get headers from event bus event
     *
     * @param event - event bus message
     * @return Try of internal header format
     */
    public Maybe<HeadersInternalRequestHeaderV2> getHeadersFromEB(Message<String> event) {
        return Try.of(event::headers) // Get headers
                .mapException(e -> new JsonSchemaException("Header data missing from event"))
                .onFailure(e -> defaultLogger.error("Error while getting header data: ", e))
                .flatMap(headers -> Try.ofNullable(headers.get(VERTX_EVENT_BUS_HEADER_KEY)))
                .mapException(e -> new JsonSchemaException("headerJson missing from Header data"))
                .onFailure(e -> defaultLogger.error("Error while getting headerJson from header: ", e))
                .flatMap(JsonObject::fromJson)
                .toMaybe()
                .flatMap(json -> schemaManager.validateJson(vertx, "", json.toString(),
                        "headers:internal-request-header:v2", defaultLogger)
                        .andThen(Maybe.just(json.toString())))
                .flatMap(x -> Json.decodeValue(x, HeadersInternalRequestHeaderV2.class).toMaybe());
    }

    /**
     * Create clients from internal headers
     *
     * @param headers       - internal headers
     * @param wvClients     - wv client pool cache
     * @param contextLogger - logger
     * @return Clients for context
     */
    public Maybe<DefaultClients> createClients(HeadersInternalRequestHeaderV2 headers,
                                               WorldviewClientsCache wvClients, ContextLogger contextLogger) {
        var builder = DefaultClients.builder();
        Try.of(() ->
                new TLEventClient(this.builder, headers, contextLogger))
                .onSuccess(builder::withEvents);

        TLAwsRegistry.getClient(contextLogger, this.builder.getModuleContext())
                .onSuccess(builder::withAWSClient);

        String appName = headers.getContext().getAppName();
        if (Strings.isNullOrEmpty(appName)) {
            appName = StringUtils.substringBefore(headers.getEventName(), ":");
        }
        var dataspace = headers.getDataspace();
        String dbName = String.format("%s-%s-db", appName, dataspace);
        String finalAppName = appName;
        DbConfig dbConfig = DbConfig.builder()
                .setDbName(dbName)
                .setAppName(finalAppName)
                .setDataspace(dataspace)
                .build();

        Maybe<DefaultClients.DefaultClientsBuilder> wvBuilder;
        if (EnvironmentUtils.isWvEnabled()) {
            wvBuilder = wvClients.getClient(vertx, dbConfig)
                    .map(builder::withDatabase);
        } else {
            wvBuilder = Maybe.just(builder);
        }

        Maybe<DefaultClients.DefaultClientsBuilder> secretBuilder = wvBuilder
                .map(bld -> builder.withSecretClientRx(SMClientRxFactory.getSecretClientRx()));

        Maybe<DefaultClients.DefaultClientsBuilder> authzBuilder =
                createTLAuthzClient(contextLogger)
                        .map(builder::withAuthzClient)
                        .doOnError(e -> contextLogger.error("Failed to construct authz client", e))
                        .onErrorResumeNext((Function<? super Throwable,
                                ? extends MaybeSource<? extends DefaultClients.DefaultClientsBuilder>>)
                                ex -> Maybe.error(
                                        new DnpContextInitializationException(
                                                DnpContextBuilder.BuilderType.NON_RX, ex)
                                )
                        );


        return authzBuilder
                .flatMap(bld -> secretBuilder)
                .map(bld -> builder.build());
    }

    /**
     * Create clients from internal headers
     *
     * @param headers       - internal headers
     * @param wvDatabase    - wv existing database
     * @param contextLogger - logger
     * @return Clients for context
     */
    public Maybe<DefaultClients> createClients(HeadersInternalRequestHeaderV2 headers, Database wvDatabase,
                                               ContextLogger contextLogger) {
        var builder = DefaultClients.builder();
        Try.of(() -> new TLEventClient(this.builder, headers, contextLogger))
                .onSuccess(builder::withEvents);

        TLAwsRegistry.getClient(contextLogger, this.builder.getModuleContext())
                .onSuccess(builder::withAWSClient);

        if (EnvironmentUtils.isWvEnabled()) {
            builder.withDatabase(wvDatabase);
        }

        return createTLAuthzClient(contextLogger)
                .map(builder::withAuthzClient)
                .map(b -> builder.build());

    }

    /**
     * Create clients from internal headers
     *
     * @param headers       - internal headers
     * @param contextLogger - logger
     * @return Clients for context
     */
    public Maybe<DefaultClients> createClients(HeadersInternalRequestHeaderV2 headers, ContextLogger contextLogger) {
        var builder = DefaultClients.builder();
        Try.of(() ->
                new TLEventClient(this.builder, headers, contextLogger))
                .onSuccess(builder::withEvents);

        TLAwsRegistry.getClient(contextLogger, this.builder.getModuleContext())
                .onSuccess(builder::withAWSClient);

        return createTLAuthzClient(contextLogger)
                .map(builder::withAuthzClient)
                .map(b -> builder.build());
    }

    /**
     * Create the "fromMethod" for this app and event using the current environment.
     *
     * @param appName   - Application name
     * @param eventName - Event name
     * @return "fromMethod" of "environment:application:event"
     */
    public static String createFromMethod(String appName, String eventName) {
        appName = ApplicationContext.getAppName().orElse(appName);
        return String.join(FROM_METHOD_DELIMITER, ENVIRONMENT, appName, eventName);
    }

    /**
     * Parse an exising "fromMethod" into parts.
     *
     * @param fromMethod - "fromMethod" field of event header
     * @return Encoded information
     */
    public static FromMethodInfo parseFromMethod(String fromMethod) {
        String[] parts = fromMethod.split(FROM_METHOD_DELIMITER);
        if (parts.length < 3) {
            throw new IllegalArgumentException("Invalid fromMethod: " + fromMethod);
        }

        return new FromMethodInfo(parts);
    }

    public Completable validateJson(Vertx vertx, String appName, String json,
                                    String topic, ContextLogger contextLogger) {
        return schemaManager.validateJson(vertx, appName, json, topic, contextLogger);
    }

    /**
     * @param input         the input message.
     * @param moduleContext the module context.
     * @param <T>           the input message type.
     * @return the input message if the application health check is healthy.
     *         Otherwise throws a ServiceUnavailableException.
     */
    public <T> Try<T> verifyHealthCheck(T input, ModuleContext moduleContext) {
        int healthCheckId = moduleContext.moduleHash();
        if (ApplicationHealthCheck.isHealthy(healthCheckId)) {
            return Try.success(input);
        } else {
            var failedHC = ApplicationHealthCheck.getFailedHealthChecksNamesAndReasons(healthCheckId);
            var failedHCToLog = failedHC.stream()
                    .map(pair -> pair.getLeft() + ": '" + pair.getRight() + "'")
                    .collect(Collectors.toList());
            defaultLogger.warn("The following Health Checks are not healthy: {}", failedHCToLog);
            var failedHCNames = failedHC.stream().map(Pair::getLeft).collect(Collectors.toList());
            return Try.failure(
                    new ServiceTemporaryUnavailableException("The " + moduleContext.getAppName()
                            + " service is unavailable at this time. Please try again later. "
                            + "Failed health checks " + failedHCNames));
        }
    }

    /**
     * Prepend the Forwarding prefix to a specified suffix to create an event prefix.
     *
     * @param suffix - suffix
     * @return Forwarding event prefix
     */
    public static String formatFwdPrefix(String suffix) {
        return FORWARD_EVENT_PREFIX + suffix + ":";
    }

    private Maybe<TLAuthzClient> createTLAuthzClient(ContextLogger contextLogger) {
        return Maybe.defer(() -> TLAuthzTokenFactory.getInstance().getTokenClient(builder)
                .flatMapMaybe(tokenClient -> createSolutionClient(contextLogger).flatMap(solutionClient ->
                        new TLAuthzClient(contextLogger, this.builder, tokenClient, solutionClient).initialize()))
                .doOnError(e -> contextLogger.error("Failed to construct authz client", e)));
    }

    private Maybe<SolutionClientImpl> createSolutionClient(ContextLogger contextLogger) {
        HeadersInternalRequestHeaderV2 header = builder.getHeader();
        String processNetworkId = header.getProcessNetworkId();

        HeaderContextV2 headerContext = header.getContext();
        String appName = headerContext.getAppName();
        String ownerId = headerContext.getOwnerId();

        EventClientRx eventClientRx = new EventClientRxImpl(builder);
        String disableSolutionIdLookupString =
                (String) builder.getModuleContext().getConfigMap().get(DISABLE_SOLUTION_ID_LOOKUP_KEY);
        boolean disableSolutionIdLookup = Boolean.parseBoolean(disableSolutionIdLookupString);
        contextLogger.trace("disable SolutionId lookup ? {}", disableSolutionIdLookup);
        if (disableSolutionIdLookup) {
            String solutionId = StringUtils.defaultString(
                    (String) builder.getModuleContext().getConfigMap().get(SOLUTION_ID_KEY));
            return Maybe.just(new SolutionClientImpl(solutionId));
        } else {
            return SolutionIdCache.getSolutionId(appName, ownerId, processNetworkId, eventClientRx, defaultLogger)
                    .onErrorResumeNext(ex -> Single.just(StringUtils.EMPTY))
                    .toMaybe()
                    .map(SolutionClientImpl::new);
        }
    }

    /**
     *
     * Translate method used to substitute resource keys in eventResponse with resourceValues using translateClient.
     * It builds the translate Client using the header and solutionId passed in the parameters and DnpBuilder
     * initialized with the utils class.
     * example of substitution:
     *
     * input -
     *  "payload": {
     *     "translatedResult": {
     *       "i18n.solution.incident.farewellMessage.i18n": "Bye {{name}} this is {{ID}}",
     *       "i18n.solution.incident.welcomeMessage.i18n": "Hello {{name}} this is {{ID}}"
     *     }
     *   }
     *   solutionId - local
     *   headers - headers with AppName, language 'en'
     *
     *   resourceValues for language en (retrieved from 'RESOURCE_TABLE:{local}' hash) -
     *        "incident.farewellMessage": "resourceValue1ForEn"
     *        "incident.welcomeMessage": "resourceValue2ForEn"
     *
     *  output -
     *  "payload": {
     *           "translatedResult": {
     *             "resourceValue1ForEn": "Bye {{name}} this is {{ID}}",
     *             "resourceValue2ForEn": "Hello {{name}} this is {{ID}}"
     *           }
     *         }
     *
     *
     *
     *
     * @param payload       the response payload.
     * @param solutionId    solutionId associated with the request.
     * @param header        headers to construct translate client.
     *                      
     * @return the translated payload or the same payload if there is an error.
     */
    public String translatePayload(String payload, String solutionId, HeadersInternalRequestHeaderV2 header) {
        Matcher matcher = pattern.matcher(payload);
        String[] finalKeys = new String[0];
        while (matcher.find()) {
            finalKeys = ArrayUtils.addAll(finalKeys, StringUtils.split(matcher.group(), " "));
        }
        if (ArrayUtils.isNotEmpty(finalKeys)) {
            TranslateClientImpl translateClient = new TranslateClientImpl(builder.getRedisClient(), header,
                    solutionId, builder.getLogger(), new EventClientRxImpl(builder));
            Map<String, String> translatedMap = translateClient.translate(finalKeys);
            String[] translatedKeys = translatedMap.values().stream().map(StringEscapeUtils::escapeHtml4)
                    .toArray(String[]::new);
            return StringUtils.replaceEach(payload, translatedMap.keySet().toArray(new String[0]), translatedKeys);
        } else {
            return payload;
        }
    }
    
    /**
     *
     * Translate method used to substitute resource keys in eventResponse with resourceValues using translateClient.
     * 
     * example of substitution:
     *
     * input -
     *  "payload": {
     *     "translatedResult": {
     *       "i18n.solution.incident.farewellMessage.i18n": "Bye {{name}} this is {{ID}}",
     *       "i18n.solution.incident.welcomeMessage.i18n": "Hello {{name}} this is {{ID}}"
     *     }
     *   }
     *   solutionId - local
     *   headers - headers with AppName, language 'en'
     *
     *   resourceValues for language en (retrieved from 'RESOURCE_TABLE:{local}' hash) -
     *        "incident.farewellMessage": "resourceValue1ForEn"
     *        "incident.welcomeMessage": "resourceValue2ForEn"
     *
     *  output -
     *  "payload": {
     *           "translatedResult": {
     *             "resourceValue1ForEn": "Bye {{name}} this is {{ID}}",
     *             "resourceValue2ForEn": "Hello {{name}} this is {{ID}}"
     *           }
     *         }
     *
     *
     *
     *
     * @param payload       the response payload.
     * @param context       the TLContext of the internal message
     *
     * @return the translated payload or the same payload if there is an error.
     */
    public String translatePayload(String payload, TLContext context) {
        Matcher matcher = pattern.matcher(payload);
        String[] finalKeys = new String[0];
        while (matcher.find()) {
            finalKeys = ArrayUtils.addAll(finalKeys, StringUtils.split(matcher.group(), " "));
        }
        if (ArrayUtils.isNotEmpty(finalKeys)) {
            Map<String, String> translatedMap = context instanceof DnpContextRx ? ((DnpContextRx)context)
                    .translate().translate(finalKeys) : context instanceof DnpContextJs ? ((DnpContextJs)context)
                    .translate().translate(finalKeys) : ((DnpContext)context).translate().translate(finalKeys);
            String[] translatedKeys = translatedMap.values().stream().map(StringEscapeUtils::escapeHtml4)
                    .toArray(String[]::new);
            return StringUtils.replaceEach(payload, translatedMap.keySet().toArray(new String[0]), translatedKeys);
        } else {
            return payload;
        }
    }

    public static class FromMethodInfo {

        private final String environment;
        private final String appName;
        private final String eventName;

        FromMethodInfo(String[] parts) {
            List<String> infoParts = Lists.newArrayList(parts);
            this.environment = infoParts.remove(0);
            this.appName = infoParts.remove(0);
            this.eventName = String.join(":", infoParts);
        }

        public String getEnvironment() {
            return environment;
        }

        public String getAppName() {
            return appName;
        }

        public String getEventName() {
            return eventName;
        }
    }

    public enum DataObjectEventType {
        CREATE("create"),
        READ("read"),
        UPDATE("update"),
        DELETE("delete"),
        QUERY("query"),
        BROWSE("browse"),
        BULK_READ("bulkread"),
        IDENTITY("identity");

        private final String type;
        private final String prefix;

        DataObjectEventType(String type) {
            this.type = type;
            this.prefix = type + "-";
        }

        public String prefix() {
            return prefix;
        }

        @Override
        public String toString() {
            return type;
        }
    }

    /**
     * Construct the request event name for a CRUDQB event on a data object.
     *
     * @param dataObject - Data object (full name)
     * @param eventType  - CRUDQB event type
     * @return Event name
     */
    public static String constructRequestEvent(String dataObject, DataObjectEventType eventType) {
        String[] parts = dataObject.split(":");
        return parts.length == 3
               ? String.join(":", parts[0], eventType.prefix() + parts[1], parts[2])
               : "";
    }

    /**
     * Construct the response event name for a CRUDQB event on a data object.
     *
     * @param dataObject - Data object (full name)
     * @param eventType  - CRUDQB event type
     * @return Event response in the [app]:[eventType]-[object]-response:[version] format.
     */
    public static String constructResponseEvent(String dataObject, DataObjectEventType eventType) {
        String[] parts = dataObject.split(":");
        return parts.length == 3
               ? String.join(":", parts[0], eventType.prefix() + parts[1] + "-response", parts[2])
               : "";
    }

    /**
     * Get the CRUDQB event type for the given event name which is in [app]:[eventType]-[object]:[version] format.
     *
     * @param eventName - Event name
     * @return DataObjectEventType
     */
    public static Try<DataObjectEventType> getEventType(String eventName) {
        return Try.of(() -> eventName.split(":"))
                .filter(parts -> parts.length > 1)
                .mapException(ex -> new IllegalArgumentException("Invalid event name: " + eventName))
                .map(parts -> parts[1])
                .map(part -> {
                    if (part.startsWith(DataObjectEventType.CREATE.prefix())) {
                        return DataObjectEventType.CREATE;
                    }

                    if (part.startsWith(DataObjectEventType.READ.prefix())) {
                        return DataObjectEventType.READ;
                    }

                    if (part.startsWith(DataObjectEventType.UPDATE.prefix())) {
                        return DataObjectEventType.UPDATE;
                    }

                    if (part.startsWith(DataObjectEventType.DELETE.prefix())) {
                        return DataObjectEventType.DELETE;
                    }

                    if (part.startsWith(DataObjectEventType.QUERY.prefix())) {
                        return DataObjectEventType.QUERY;
                    }

                    if (part.startsWith(DataObjectEventType.BROWSE.prefix())) {
                        return DataObjectEventType.BROWSE;
                    }

                    if (part.startsWith(DataObjectEventType.BULK_READ.prefix())) {
                        return DataObjectEventType.BULK_READ;
                    }

                    if (part.startsWith(DataObjectEventType.IDENTITY.prefix())) {
                        return DataObjectEventType.IDENTITY;
                    }

                    throw new IllegalArgumentException("Invalid event type for event name: " + eventName);
                });
    }

    /**
     * Convert a dataObject string in the [app]:[object]:[version] format to a schemaId in the [app]:[object] format.
     *
     * @param dataObject - Data object, ex. foo:bar:v1
     * @return Schema ID, ex. foo:bar
     */
    public static String convertDataObjectToSchemaId(String dataObject) {
        return Try.of(() -> StringUtils.substringBeforeLast(dataObject, ":v")).orElse("");
    }

    /**
     * Extract the schema version from a dataObject string in the [app]:[object]:[version] format.
     *
     * @param dataObject - Data object, ex. foo:bar:v1
     * @return Version, ex. 1
     */
    public static int extractSchemaVersionFromDataObject(String dataObject) {
        return Try.of(() -> StringUtils.substringAfterLast(dataObject, ":v"))
                .map(Integer::parseInt)
                .orElse(1);
    }

    /**
     * Append a default schema version to a generic event only if it is not already present.
     *
     * @param event - Generic event
     * @param def   - Default schema version value
     * @return Possibly updated generic event
     */
    public static GenericTLObject appendSchemaVersionToEvent(GenericTLObject event, int def) {
        return event.get("schemaVersion") == null ? event.with("schemaVersion", def) : event;
    }
}
