package com.tracelink.dnp.sdk.utils;

import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.networknt.schema.JsonSchemaException;
import com.tracelink.dnp.api.context.EventHeaders;
import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.api.context.logging.ContextLogger;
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
import com.tracelink.dnp.sdk.awsclient.TLAwsRegistry;
import com.tracelink.dnp.sdk.context.ApplicationContext;
import com.tracelink.dnp.sdk.context.DefaultClients;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.events.client.TLEventClient;
import com.tracelink.dnp.sdk.exceptions.DnpContextInitializationException;
import com.tracelink.dnp.sdk.health.check.ApplicationHealthCheck;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupRegistry;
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
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Date;
import java.util.List;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.COLON_DELIMITER;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.PROMETHEUS_OWNER_ID;
import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.apache.commons.lang3.StringUtils.defaultIfEmpty;

public class EventUtils {

    public static final String VERTX_EVENT_BUS_HEADER_KEY = "headerJson";
    private static final String FROM_METHOD_DELIMITER = ":";
    private static final String ENVIRONMENT = EnvironmentUtils.getNamespace();
    private final Vertx vertx;
    private final ContextLogger defaultLogger;
    private final DnpContextBuilder builder;
    private final JsonSchemaManager schemaManager;

    /**
     * Constructor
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

        return Json.convertValue(existingHeader, HeadersInternalRequestHeaderV2.class)
                .onSuccess(hdr -> {
                    // TODO Discussion to be done on handling the AUTHZ Token
                    hdr.getContext()
                            .withAuthzToken(defaultIfEmpty(existingHeader.getContext().getAuthzToken(), "Authz"))
                            .withEventId(uuid())
                            .withAppName(appName)
                            .withTimestamp(utcNow());

                    hdr.withEventName(topic)
                            .withFromMethod(createFromMethod(appName, existingHeader.getEventName()))
                            .withIsMock(false);
                })
                .getOrElseGet(ex -> {
                    // TODO Discussion to be done on handling the AUTHZ Token
                    HeaderContextV2 contextV2 = new HeaderContextV2()
                            .withAuthzToken(defaultIfEmpty(existingHeader.getContext().getAuthzToken(), "Authz"))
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
                            .withFromMethod(createFromMethod(appName, existingHeader.getEventName()))
                            .withStack(existingHeader.getStack())
                            .withSpanId(existingHeader.getSpanId())
                            .withTraceId(existingHeader.getTraceId())
                            .withContextualOwner(existingHeader.getContextualOwner())
                            .withProcessNetworkId(existingHeader.getProcessNetworkId())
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
    public HeadersInternalRequestHeaderV2
            convertHeaderExternalToInternalV1(HeadersExternalRequestHeaderV1 externalHeader,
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
    public HeadersInternalRequestHeaderV2
                    convertHeaderExternalToInternalV1(HeadersExternalRequestHeaderV1 externalHeader,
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
    public Single<HeadersExternalRequestHeaderV1>
            convertHeaderInternalToExternalV1(HeadersInternalRequestHeaderV2 internalHeader) {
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
    public HeadersExternalResponseHeaderV1
            convertHeadersInternalToExternalV1(HeadersInternalResponseHeaderV2 internalHeader, String errorCode) {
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
                .withErrMsg(internalHeader.getErrMsg());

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
     * Get prefix from Redis and sets the Owner in header based on the lookup owner
     * @param headerV2 - Internal Header Request
     * @param prefixLookupManager - PrefixLookup Manager Instance
     * @param logger - ContextLogger
     * @return Prefix retrieved from Redis or Error if prefix not found
     */
    public Single<Pair<HeadersInternalRequestHeaderV2, String>> getPrefix(HeadersInternalRequestHeaderV2 headerV2,
                                          PrefixLookupManager prefixLookupManager,
                                          ContextLogger logger) {
        if (PropertiesUtils.disableRouting()) {
            return Single.just(Pair.of(headerV2, ""));
        } else {
            var appName = headerV2.getContext().getAppName();
            var owner = headerV2.getContextualOwner();
            var eventName = headerV2.getEventName();
            String key = StringUtils.joinWith(COLON_DELIMITER, appName, owner, eventName);
            logger.trace(String.format("Looking up prefix [%s:%s:%s]", appName, owner, eventName));
            return prefixLookupManager
                    .getPrefix(appName, owner, eventName)
                    .map(prefix -> {
                        logger.trace("prefix retrieved: [{}]", key);
                        HeaderContextV2 context = headerV2.getContext();
                        context.setOwnerId(headerV2.getContextualOwner());
                        return Pair.of(headerV2.withContext(context), prefix);
                    })
                    .onErrorResumeNext(ign ->
                            prefixLookupManager
                                    .getPrefix(appName, PROMETHEUS_OWNER_ID, eventName)
                                    .map(prefix -> {
                                        logger.trace("prefix retrieved: [{}:{}:{}][{}]", appName, PROMETHEUS_OWNER_ID,
                                                eventName, prefix);
                                        HeaderContextV2 context = headerV2.getContext();
                                        context.setOwnerId(PROMETHEUS_OWNER_ID);
                                        return Pair.of(headerV2.withContext(context), prefix);
                                    }))
                    .doOnError(throwable -> logger.debug("Could not find any prefix for key [{}]", key));
        }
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
                new TLEventClient(this.builder, PrefixLookupRegistry.getPrefixLookupManager(), headers, contextLogger))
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
                    createTLAuthzClient(headers, contextLogger)
                                .map(builder::withAuthzClient)
                                .doOnError(e -> contextLogger.error("Failed to construct authz client", e))
                                .onErrorResumeNext((Function<? super Throwable,
                                            ? extends MaybeSource<? extends DefaultClients.DefaultClientsBuilder>>)
                                            ex -> Maybe.error(
                                                        new DnpContextInitializationException(
                                                                    DnpContextBuilder.BuilderType.NON_RX, ex)
                                            )
                                );


        return secretBuilder
                .flatMap(bld -> authzBuilder)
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
        Try.of(() -> new TLEventClient(this.builder, PrefixLookupRegistry.getPrefixLookupManager(),
                headers, contextLogger))
                .onSuccess(builder::withEvents);

        TLAwsRegistry.getClient(contextLogger, this.builder.getModuleContext())
                .onSuccess(builder::withAWSClient);

        if (EnvironmentUtils.isWvEnabled()) {
            builder.withDatabase(wvDatabase);
        }

        return createTLAuthzClient(headers, contextLogger)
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
                new TLEventClient(this.builder, PrefixLookupRegistry.getPrefixLookupManager(), headers, contextLogger))
                .onSuccess(builder::withEvents);

        TLAwsRegistry.getClient(contextLogger, this.builder.getModuleContext())
                .onSuccess(builder::withAWSClient);

        return createTLAuthzClient(headers, contextLogger)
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
     * @param input the input message.
     * @param moduleContext the module context.
     * @param <T>   the input message type.
     * @return the input message if the application health check is healthy.
     *         Otherwise throws a ServiceUnavailableException.
     */
    public <T> Try<T> verifyHealthCheck(T input, ModuleContext moduleContext) {
        return ApplicationHealthCheck.isHealthy(moduleContext.moduleHash())
               ? Try.success(input)
               : Try.failure(new ServiceTemporaryUnavailableException(
                "The service is unavailable at this time. Please try again later"));
    }

    private Maybe<TLAuthzClient> createTLAuthzClient(HeadersInternalRequestHeaderV2 headers,
                ContextLogger contextLogger) {
        var client = new TLAuthzClient(contextLogger, this.builder);
        return client.initialize(defaultIfEmpty(headers.getContext().getAuthzToken(), "Authz"),
                defaultIfEmpty(headers.getFromMethod(),
                        createFromMethod(headers.getContext().getAppName(), headers.getEventName())));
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
        BROWSE("browse");

        private final String prefix;
        DataObjectEventType(String prefix) {
            this.prefix = prefix + "-";
        }

        public String prefix() {
            return prefix;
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
     * @return Event name
     */
    public static String constructResponseEvent(String dataObject, DataObjectEventType eventType) {
        String[] parts = dataObject.split(":");
        return parts.length == 3
                ? String.join(":", parts[0], eventType.prefix() + parts[1] + "-response", parts[2])
                : "";
    }

    /**
     * Get the CRUDQB event type for the given event name.
     *
     * @param eventName - Event name
     * @return DataObjectEventType
     */
    public static Try<DataObjectEventType> getEventType(String eventName) {
        return Try.of(() -> eventName.split(":"))
                .filter(parts -> parts.length > 1)
                .mapException(ex -> new IllegalArgumentException("Invalid event name: " + eventName))
                .map(parts -> parts[1].split("-")[0])
                .map(verb -> DataObjectEventType.valueOf(verb.toUpperCase()));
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
