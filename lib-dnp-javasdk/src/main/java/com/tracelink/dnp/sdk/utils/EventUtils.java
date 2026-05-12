package com.tracelink.dnp.sdk.utils;

import com.github.jknack.handlebars.internal.text.StringEscapeUtils;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.networknt.schema.JsonSchemaException;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.api.exceptions.SolutionIdLookupException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.externalrequestheaderv1.HeadersExternalRequestHeaderV1;
import com.tracelink.dnp.pojos.headers.externalresponseheaderv1.HeadersExternalResponseHeaderV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.context.solution.SolutionClientImpl;
import com.tracelink.dnp.sdk.context.solution.SolutionIdCache;
import com.tracelink.dnp.sdk.context.transport.EventClientImpl;
import com.tracelink.dnp.sdk.context.transport.rx.EventClientRxImpl;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.ArrayUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.lang.reflect.Field;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_AUTHZ_TOKEN;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.S3_SOLUTION_ID_FALLBACK;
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
    private final JsonSchemaManager schemaManager;

    /**
     * Constructor
     *
     * @param builder - The context builder
     */
    public EventUtils(DnpContextBuilder builder) {
        this.vertx = builder.getVertx();
        this.defaultLogger = builder.getLogger();
        this.schemaManager = JsonSchemaManager.getInstance(builder.getModuleContext());
    }

    /**
     * Copy constructor
     *
     * @param utils  - Copy utils
     * @param logger - override logger
     */
    public EventUtils(EventUtils utils, ContextLogger logger) {
        this.vertx = utils.vertx;
        this.defaultLogger = logger;
        this.schemaManager = utils.schemaManager;
    }

    public static String convertSchemaIdToObjectTypeName(String schemaId) {
        return Try.of(() -> StringUtils.substringAfterLast(schemaId, ":")).orElse("");
    }

    /**
     * Function for creating the headers
     *
     * @param existingHeader - existing header to build new header from
     * @return Internal header
     */
    public HeadersInternalRequestHeaderV2 createHeaderV2(HeadersInternalRequestHeaderV2 existingHeader) {
        return createHeaderV2(existingHeader, null, null);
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
        return createHeaderV2(existingHeader, appName, topic, defaultLogger);
    }

    /**
     * Static function for creating the headers
     *
     * @param existingHeader - existing header to build new header from
     * @param appName        - name of the app to send message
     * @param topic          - existing topic
     * @param logger         - Context logger
     * @return new internal header
     */
    public static HeadersInternalRequestHeaderV2 createHeaderV2(HeadersInternalRequestHeaderV2 existingHeader,
                                                                String appName, String topic, ContextLogger logger) {
        String authz = defaultIfEmpty(existingHeader.getContext().getAuthzToken(), DEFAULT_AUTHZ_TOKEN);
        String fromEvent = defaultIfEmpty(existingHeader.getEventName(),
                defaultIfEmpty((String) existingHeader.getAdditionalProperties().get(HEADER_MESSAGE_TYPE_KEY),
                        "none"));

        String appNameRef = defaultIfEmpty(appName, existingHeader.getContext().getAppName());
        String topicRef = defaultIfEmpty(topic, existingHeader.getEventName());

        return Json.convertValue(existingHeader, HeadersInternalRequestHeaderV2.class)
                .onSuccess(hdr -> {
                    logger.debug("Successfully made deep copy of internal header");
                    // TODO Discussion to be done on handling the AUTHZ Token
                    hdr.getContext()
                            .withAuthzToken(authz)
                            .withEventId(uuid())
                            .withAppName(appNameRef)
                            .withTimestamp(utcNow());

                    hdr.withEventName(topicRef)
                            .withFromMethod(createFromMethod(appNameRef, fromEvent))
                            .withIsMock(false);
                })
                .getOrElseGet(ex -> {
                    logger.warn(String.format(
                            "Failed to make deep copy of internal header %s, making shallow copy instead",
                            existingHeader), ex);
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
                            .withStack(Maps.newHashMap(existingHeader.getStack()))
                            .withSpanId(existingHeader.getSpanId())
                            .withTraceId(existingHeader.getTraceId())
                            .withTraceparent(existingHeader.getTraceparent())
                            .withTracestate(existingHeader.getTracestate())
                            .withContextualOwner(existingHeader.getContextualOwner())
                            .withProcessNetworkId(existingHeader.getProcessNetworkId())
                            .withPartnerNetworkNodeId(existingHeader.getPartnerNetworkNodeId())
                            .withBusinessObjectTypeId(existingHeader.getBusinessObjectTypeId())
                            .withServiceId(existingHeader.getServiceId())
                            .withEnableTracing(existingHeader.getEnableTracing())
                            .withContext(contextV2)
                            .withIsMock(false);
                });
    }

    /**
     * Function for creating the headers with certain specified fields to overwrite normal functionality
     *
     * @param existingHeader     - existing header to build new header from
     * @param appName            - Name of app to send message
     * @param topic              - existing topic
     * @param overrideHeadersMap - Map of the header fields you want to override
     * @return Internal header
     */
    public HeadersInternalRequestHeaderV2 createHeadersV2Override(
            HeadersInternalRequestHeaderV2 existingHeader,
            String appName, String topic,
            Map<String, String> overrideHeadersMap) {
        return overrideInternalRequestHeaders(createHeaderV2(existingHeader, appName, topic, defaultLogger),
                overrideHeadersMap);
    }

    /**
     * Function for creating the headers with certain specified fields to overwrite normal functionality
     *
     * @param existingHeader     - existing header to build new header from
     * @param overrideHeadersMap - Map of the fields you want to override
     * @return Internal header
     */
    public HeadersInternalRequestHeaderV2 createHeadersV2Override(
            HeadersInternalRequestHeaderV2 existingHeader,
            Map<String, String> overrideHeadersMap) {
        return overrideInternalRequestHeaders(
                createHeaderV2(existingHeader, null, null, defaultLogger), overrideHeadersMap);
    }

    /**
     * Function for creating the headers with certain specified fields to overwrite normal functionality
     *
     * @param existingHeader     - existing header to build new header from
     * @param overrideHeadersMap - Map of the fields you want to override
     * @return Internal header
     */
    public static HeadersInternalRequestHeaderV2 overrideInternalRequestHeaders(
            HeadersInternalRequestHeaderV2 existingHeader, Map<String, String> overrideHeadersMap) {

        Optional.ofNullable(overrideHeadersMap).orElse(new HashMap<>())
                .forEach((key, value) -> {
                    Field temp = null;
                    try {
                        temp = existingHeader.getClass().getDeclaredField(key);
                        temp.setAccessible(true);
                        temp.set(existingHeader, value);
                    } catch (NoSuchFieldException | IllegalAccessException e) {
                        // Do nothing as this field is not part of the header and should be skipped
                        // But this is a big problem as something was added to HeadersOverride
                        // that is not part of HeadersInternalRequestHeaderV2
                        // Might be worth logging an error in this case but we cant use the default logger
                    }
                });
        return existingHeader;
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
                .withAuthzToken(defaultIfEmpty(authzToken, DEFAULT_AUTHZ_TOKEN))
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
        if (StringUtils.equals(internalHeader.getErrCode(), "500_INTERNAL_SERVER_ERROR")
                || StringUtils.equals(internalHeader.getExceptionName(),
                InternalServerErrorException.class.getSimpleName())) {
            internalHeader.setErrMsg(genericMessage);
        }

        String erCode = StringUtils.defaultIfEmpty(internalHeader.getErrCode(),
                StringUtils.defaultIfEmpty(errorCode, "200_OK"));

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
                .onErrorResumeNext(err -> Single.error(
                        new BadRequestException("Invalid topic, doesn't include appName")));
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
     * Create the "fromMethod" for this app and event using the current environment.
     *
     * @param appName   - Application name
     * @param eventName - Event name
     * @return "fromMethod" of "environment:application:event"
     */
    public static String createFromMethod(String appName, String eventName) {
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
     * Prepend the Forwarding prefix to a specified suffix to create an event prefix.
     *
     * @param suffix - suffix
     * @return Forwarding event prefix
     */
    public static String formatFwdPrefix(String suffix) {
        return FORWARD_EVENT_PREFIX + suffix + ":";
    }

    /**
     * Create a Solution Client.
     *
     * @param builder - DNP context builder
     * @param logger  - Context logger
     * @param isRx    - true if this is coming from DnpContextRxImpl, otherwise false (coming from DnpContextImpl)
     * @return New SolutionClientImpl
     */
    public static Maybe<SolutionClientImpl> createSolutionClient(DnpContextBuilder builder,
                                                                 ContextLogger logger,
                                                                 Boolean isRx) {
        HeadersInternalRequestHeaderV2 header = builder.getHeader();
        String processNetworkId = header.getProcessNetworkId();

        HeaderContextV2 headerContext = header.getContext();
        String appName = headerContext.getAppName();
        String ownerId = headerContext.getOwnerId();
        String dataspace = header.getDataspace();

        boolean s3SolutionIdFallback = MapUtils.getBoolean(
                builder.getModuleContext().getConfigMap(),
                S3_SOLUTION_ID_FALLBACK,
                false);

        if (isRx) {
            EventClientRx eventClientRx = new EventClientRxImpl(builder);
            return SolutionIdCache.getSolutionId(appName, ownerId, processNetworkId,
                            dataspace, eventClientRx, logger, s3SolutionIdFallback)
                    .onErrorResumeNext(ex -> {
                        String msg = String.format(
                                "Failed to get solution ID for app [%s], ownerId [%s], processNetworkId [%s]",
                                appName, ownerId, processNetworkId);
                        Throwable throwable = (ex instanceof ServiceTemporaryUnavailableException)
                                ? new ServiceTemporaryUnavailableException(msg, ex)
                                : new SolutionIdLookupException(msg, ex);
                        return Single.error(throwable);
                    })
                    .map(solutionId -> new SolutionClientImpl(solutionId, dataspace, eventClientRx,
                            logger, s3SolutionIdFallback))
                    .toMaybe();
        } else {
            EventClient eventClient = new EventClientImpl(builder);
            return SolutionIdCache.getSolutionId(appName, ownerId, processNetworkId, dataspace, eventClient,
                            logger, s3SolutionIdFallback)
                    .mapException(ex -> {
                        String msg = String.format(
                                "Failed to get solution ID for app [%s], ownerId [%s], processNetworkId [%s]",
                                appName, ownerId, processNetworkId);
                        return (ex instanceof ServiceTemporaryUnavailableException)
                                ? new ServiceTemporaryUnavailableException(msg, ex)
                                : new SolutionIdLookupException(msg, ex);
                    })
                    .toMaybe()
                    .map(solutionId -> new SolutionClientImpl(solutionId, dataspace, eventClient,
                            logger, s3SolutionIdFallback));
        }
    }

    /**
     * Translate method used to substitute resource keys in eventResponse with resourceValues using translateClient.
     * <p>
     * example of substitution:
     * <p>
     * input -
     * "payload": {
     * "translatedResult": {
     * "i18n.solution.incident.farewellMessage.i18n": "Bye {{name}} this is {{ID}}",
     * "i18n.solution.incident.welcomeMessage.i18n": "Hello {{name}} this is {{ID}}"
     * }
     * }
     * solutionId - local
     * headers - headers with AppName, language 'en'
     * <p>
     * resourceValues for language en (retrieved from 'RESOURCE_TABLE:{local}' hash) -
     * "incident.farewellMessage": "resourceValue1ForEn"
     * "incident.welcomeMessage": "resourceValue2ForEn"
     * <p>
     * output -
     * "payload": {
     * "translatedResult": {
     * "resourceValue1ForEn": "Bye {{name}} this is {{ID}}",
     * "resourceValue2ForEn": "Hello {{name}} this is {{ID}}"
     * }
     * }
     *
     * @param payload the response payload.
     * @param context the TLContext of the internal message
     * @return the translated payload or the same payload if there is an error.
     */
    public String translatePayload(String payload, TLContext context) {
        Matcher matcher = pattern.matcher(payload);
        String[] finalKeys = new String[0];
        while (matcher.find()) {
            finalKeys = ArrayUtils.addAll(finalKeys, StringUtils.split(matcher.group(), " "));
        }
        if (ArrayUtils.isNotEmpty(finalKeys)) {
            Map<String, String> translatedMap = getTranslateClient(context).translate(finalKeys);
            String[] translatedKeys = translatedMap.values().stream().map(StringEscapeUtils::escapeJson)
                    .toArray(String[]::new);
            return StringUtils.replaceEach(payload, translatedMap.keySet().toArray(new String[0]), translatedKeys);
        } else {
            return payload;
        }
    }

    private static TranslateClient getTranslateClient(TLContext context) {
        TranslateClient translateClient;
        if (context instanceof DnpContextRx) {
            translateClient = ((DnpContextRx) context).translate();
        } else if (context instanceof DnpContextJs) {
            translateClient = ((DnpContextJs) context).contextRx().translate();
        } else if (context instanceof DnpContext) {
            translateClient = ((DnpContext) context).translate();
        } else {
            throw new RuntimeException("Invalid TLContext " + context);
        }
        return translateClient;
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

    public static class StandardEventNameInfo {
        private final String appName;
        private final String objectTypeName;
        private final DataObjectEventType eventType;
        private final String fullVersion;

        private StandardEventNameInfo(String appName, String objectTypeName,
                                      DataObjectEventType eventType, String fullVersion) {
            this.appName = appName;
            this.objectTypeName = objectTypeName;
            this.eventType = eventType;
            this.fullVersion = fullVersion;
        }

        /**
         * Extracts the appName, objectTypeName and the eventType from a fully qualified event name if
         * the event name is valid.
         *
         * @param fqnEventName The fully qualified event name in the format "app:operation-object:version"
         *                     or "app:object-operation:version".
         * @return A StandardEventNameInfo containing the extracted appName, objectTypeName, eventType
         *         and version if the event name is valid.
         *         Otherwise, returns null
         */
        public static StandardEventNameInfo parse(String fqnEventName) {
            if (StringUtils.isNotBlank(fqnEventName)) {
                String[] parts = fqnEventName.split(":");
                if (parts.length >= 3) {
                    var objectTypeAndAction = DataObjectEventType.parseActionAndObjectType(parts[1]);
                    if (Objects.nonNull(objectTypeAndAction)) {
                        return new StandardEventNameInfo(parts[0], objectTypeAndAction.getKey(),
                                objectTypeAndAction.getValue(), parts[2]);
                    }
                }
            }
            return null;
        }

        public String getAppName() {
            return appName;
        }

        public String getObjectTypeName() {
            return objectTypeName;
        }

        public DataObjectEventType getEventType() {
            return eventType;
        }

        public String getFullVersion() {
            return fullVersion;
        }
    }

    public enum DataObjectEventType {
        CREATE("create", false, "new"),
        READ("read", false, "view"),
        UPDATE("update", false, "edit"),
        DELETE("delete", false, "delete"),
        QUERY("query", false, "search"),
        BROWSE("browse", false, "search"),
        BULK_READ("bulkread", false, "view"),
        IDENTITY("identity", false, "view"),
        DOWNLOAD_ATTACHMENT("download-attachment", false, "view"),
        ADD_ATTACHMENT("add-attachment", false, "edit"),
        IMPORT("import", true, "import"),
        EXPORT("export", true, "export"),
        CLONE("clone", true, "clone");

        private static final Map<String, DataObjectEventType> OPERATIONS_MAP = Stream.of(IMPORT, EXPORT, CLONE)
                .collect(Collectors.toMap(eType -> eType.type, eType -> eType));
        private static final Map<String, DataObjectEventType> EVENTS_MAP = Arrays.stream(DataObjectEventType.values())
                .filter(eType -> !OPERATIONS_MAP.containsKey(eType.type))
                .collect(Collectors.toMap(eType -> eType.type, eType -> eType));

        private final String type;
        private final boolean isObjectOperation;
        private final String operationPermissionName;

        DataObjectEventType(String type, boolean isObjectOperation, String operationPermissionName) {
            this.type = type;
            this.isObjectOperation = isObjectOperation;
            this.operationPermissionName = operationPermissionName;
        }

        /**
         * @return the mapping to the operation permission name
         */
        public String getOperationPermissionName() {
            return operationPermissionName;
        }

        /**
         * Generates an event name based on whether the event type is an object operation
         * or an event.
         *
         * @param objectTypeName The name of the object type involved in the event.
         * @return A String representing the generated event name. If the event is an object operation,
         *         the format will be "objectTypeName-operationType". Otherwise, it will be "action-objectTypeName".
         */
        public String getEventName(String objectTypeName) {
            return isObjectOperation
                    ? String.join("-", objectTypeName, this.type)
                    : String.join("-", this.type, objectTypeName);
        }

        static Pair<String, DataObjectEventType> parseActionAndObjectType(String actionAndObjectType) {
            var objectType = StringUtils.substringAfterLast(actionAndObjectType, "-");
            var action = StringUtils.remove(actionAndObjectType, "-" + objectType);
            if (!StringUtils.equalsAny(actionAndObjectType, action, objectType)) {
                var eventType = EVENTS_MAP.get(action);
                if (Objects.nonNull(eventType)) {
                    return Pair.of(objectType, eventType);
                }
                //no events matched. Swapping objectType with action to match an operation
                eventType = OPERATIONS_MAP.get(objectType);
                if (Objects.nonNull(eventType)) {
                    return Pair.of(action, eventType);
                }
            }
            return null;
        }


        @Override
        public String toString() {
            return type;
        }
    }

    /**
     * Extracts the data object name from a fully qualified event name.
     * This method attempts to parse the event name and remove the operation type,
     * returning the underlying data object name.
     *
     * @param fqnEventName The fully qualified event name in the format "app:operation-object:version"
     *                     or "app:object-operation:version".
     * @return A Try containing the extracted data object name in the format "app:object:version" if successful.
     *         If parsing fails, the Try will contain an IllegalArgumentException.
     * @throws IllegalArgumentException if the event name format is invalid or not recognized as a generic type.
     */
    public static Try<String> dataObjectFromEventName(String fqnEventName) {
        return Try.of(() -> {
            String[] parts = fqnEventName.split(":");
            if (parts.length < 3) {
                throw new IllegalArgumentException("Invalid event name: " + fqnEventName);
            }
            var eventPart = parts[1];
            for (var eventType : DataObjectEventType.values()) {
                if (eventType.isObjectOperation && eventPart.endsWith("-" + eventType.type)) {
                    return String.join(":", parts[0],
                            eventPart.substring(0, eventPart.length() - (eventType.type.length() + 1)),
                            parts[2]);
                } else if (eventPart.startsWith(eventType.type + "-")) {
                    return String.join(":", parts[0],
                            eventPart.substring(eventType.type.length() + 1),
                            parts[2]);
                }
            }

            throw new IllegalArgumentException("Event name is not a generic type: " + eventPart);
        });
    }

    /**
     * Attempts to determine the DataObjectEventType from a given short event name
     * of the format action-objectTypeName or objectTypeName-operation.
     * This method checks if the event name matches any of the predefined DataObjectEventType patterns.
     *
     * @param eventName The name of the event to analyze. This should be a string representing
     *                  the short event name.
     * @return A Try containing the matched DataObjectEventType if successful. If no match is found,
     *         the Try will contain an IllegalArgumentException.
     * @throws IllegalArgumentException if the event name does not match any known pattern.
     */
    public static Try<DataObjectEventType> fromEventName(String eventName) {
        return Try.of(() -> {

            for (DataObjectEventType type : DataObjectEventType.values()) {
                if (type.isObjectOperation && eventName.endsWith("-" + type.type)) {
                    return type;
                } else if (eventName.startsWith(type.type + "-")) {
                    return type;
                }
            }
            throw new IllegalArgumentException("Invalid event name: " + eventName);
        });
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
                ? String.join(":", parts[0], eventType.getEventName(parts[1]), parts[2])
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
                ? String.join(":", parts[0], eventType.getEventName(parts[1]) + "-response", parts[2])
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
                .flatMap(EventUtils::fromEventName);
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
