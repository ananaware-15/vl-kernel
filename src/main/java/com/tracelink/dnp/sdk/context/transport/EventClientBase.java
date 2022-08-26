package com.tracelink.dnp.sdk.context.transport;

import com.tracelink.dnp.adminutils.prefixlookup.exception.PrefixNotFoundException;
import com.tracelink.dnp.adminutils.redis.exception.KeyNotFoundException;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.DnpException;
import com.tracelink.dnp.api.exceptions.GatewayTimeoutException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.api.exceptions.ServiceTemporaryUnavailableException;
import com.tracelink.dnp.pojos.common.conditionresponsev1.CommonConditionResponseV1;
import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import com.tracelink.dnp.pojos.common.transitionresponsev1.CommonTransitionResponseV1;
import com.tracelink.dnp.pojos.common.transitionv1.CommonTransitionV1;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import com.tracelink.dnp.pojos.networkadministration.gettlregionresponsev1.NetworkAdministrationGetTlRegionResponseV1;
import com.tracelink.dnp.pojos.networkadministration.gettlregionv1.NetworkAdministrationGetTlRegionV1;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.events.client.models.HeaderInfo;
import com.tracelink.dnp.sdk.events.client.models.TopicAndDeliveryOptions;
import com.tracelink.dnp.sdk.events.client.models.VertxEvent;
import com.tracelink.dnp.sdk.exceptions.TooManyRetriesException;
import com.tracelink.dnp.sdk.metrics.EventBusMetrics;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.ErrorHandlingUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Flowable;
import io.reactivex.Single;
import io.reactivex.functions.BiFunction;
import io.reactivex.functions.Function;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.eventbus.DeliveryOptions;
import io.vertx.core.eventbus.ReplyException;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.Message;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.Map;
import java.util.Optional;

public class EventClientBase {

    private static final String FORWARDING_SERVICE_COMMON_ADDR = "forward-event";
    private static final String EVENT_HEADER_FIELD = "headerJson";
    private static final String HEADER_VERSION_FIELD = "headerVersion";
    private static final String CONDITION_HANDLER_EVENT = "common:condition:v1";
    private static final String TRANSITION_HANDLER_EVENT = "common:transition:v1";
    private static final String INVALID_EVENT = "Invalid Event";
    private static final String NETWORK_ADMIN_APP_NAME = "network-administration";
    private static final String GET_TL_REGION_EVENT_NAME = NETWORK_ADMIN_APP_NAME + ":get-tlRegion:v1";
    private static final String REGION_CONFIG_KEY = "region";
    private static final String FAILED_TO_RESOLVE_PREFIX = "Failed to resolve prefix";

    private final Vertx vertx;
    private final HeadersInternalRequestHeaderV2 header;
    protected final ContextLogger logger;
    private final EventUtils utils;
    private final ErrorHandlingUtils errorUtils = new ErrorHandlingUtils();
    private final PrefixLookupManagerVertex prefixLookupManager;
    private final ModuleContext moduleContext;

    protected EventClientBase(DnpContextBuilder builder) {
        this.vertx = builder.getVertx();
        this.header = builder.getHeader();
        this.logger = builder.getLogger();
        this.utils = new EventUtils(builder);
        this.prefixLookupManager = builder.getPrefixLookupManager();
        this.moduleContext = builder.getModuleContext();
    }

    protected Single<String> getAppName(String topic) {
        return Try.ofNullable(header)
                .map(HeadersInternalRequestHeaderV2::getContext)
                .map(HeaderContextV2::getAppName)
                .filter(StringUtils::isNotEmpty)
                .recover(e -> StringUtils.substringBefore(topic, ":"))
                .filter(StringUtils::isNotEmpty)
                .mapException(e -> new NotFoundException("Invalid topic, doesn't include appName"))
                .toSingle();
    }

    protected <T extends TLObject, V extends TLObject> Single<Pair<HeadersInternalResponseHeaderV2, V>> sendRx(
            String eventName, String appName, T data, Class<V> clazz) {
        return createEvent(eventName, appName, data)
                .flatMap(this::sendMsg)
                .flatMap(response -> Json.decodeValue(response.getRight(), clazz)
                        .map(responseClazz -> Pair.of(response.getLeft(), responseClazz))
                        .toSingle())
                .onErrorResumeNext(ex -> mapException(ex, eventName, appName));
    }

    protected <T extends TLObject, V extends TLObject> Single<Pair<HeadersInternalResponseHeaderV2, V>> sendRx(
            String eventName, String appName, T data, Class<V> clazz, Map<String, String> overrideHeadersMap) {
        return createEvent(eventName, appName, data, overrideHeadersMap)
                .flatMap(this::sendMsg)
                .flatMap(response -> Json.decodeValue(response.getRight(), clazz)
                        .map(responseClazz -> Pair.of(response.getLeft(), responseClazz))
                        .toSingle())
                .onErrorResumeNext(ex -> mapException(ex, eventName, appName));
    }

    /**
     * Overload to send an event using a custom header.
     */
    private <T extends TLObject, V extends TLObject> Single<V> sendRx(String eventName,
                                                                      String appName,
                                                                      T data,
                                                                      Class<V> clazz,
                                                                      HeadersInternalRequestHeaderV2 headerV2) {
        return createEvent(eventName, appName, data, headerV2)
                .flatMap(this::sendMsg)
                .flatMap(response -> Json.decodeValue(response.getRight(), clazz).toSingle())
                .onErrorResumeNext(ex -> mapException(ex, eventName, appName));
    }

    /**
     * Overload to send an event using a custom header.
     */
    private <T extends TLObject, V extends TLObject> Single<V> sendRx(String eventName,
                                                                      String appName,
                                                                      T data,
                                                                      Class<V> clazz,
                                                                      HeadersInternalRequestHeaderV2 headerV2,
                                                                      Map<String, String> overrideHeadersMap) {
        return createEvent(eventName, appName, data, headerV2, overrideHeadersMap)
                .flatMap(this::sendMsg)
                .flatMap(response -> Json.decodeValue(response.getRight(), clazz).toSingle())
                .onErrorResumeNext(ex -> mapException(ex, eventName, appName));
    }

    protected Single<String> sendRx(String eventName, String appName, TLObject data) {
        return createEvent(eventName, appName, data)
                .flatMap(this::sendMsg)
                .map(Pair::getRight)
                .onErrorResumeNext(ex -> mapException(ex, eventName, appName));
    }

    protected Single<String> sendRx(
            String eventName, String appName, TLObject data, Map<String, String> overrideHeadersMap) {
        return createEvent(eventName, appName, data, overrideHeadersMap)
                .flatMap(this::sendMsg)
                .map(Pair::getRight)
                .onErrorResumeNext(ex -> mapException(ex, eventName, appName));
    }

    protected Single<Pair<HeadersInternalResponseHeaderV2, String>> sendRx(
            String eventName, String appName, String data) {
        return createEvent(eventName, appName, data)
                .flatMap(this::sendMsg)
                .onErrorResumeNext(ex -> mapException(ex, eventName, appName));
    }

    protected Single<Pair<HeadersInternalResponseHeaderV2, String>> sendRx(
            String eventName, String appName, String data, Map<String, String> overridesHeadersMap) {
        return createEvent(eventName, appName, data, overridesHeadersMap)
                .flatMap(this::sendMsg)
                .onErrorResumeNext(ex -> mapException(ex, eventName, appName));
    }

    protected Single<TLObject> sendConditionRx(TLObject data) {
        return getAppName(CONDITION_HANDLER_EVENT)
                .flatMap(appName -> createConditionEvent(appName, data)
                        .flatMap(this::sendMsg)
                        .flatMap(response -> Json.decodeValue(response.getRight(), CommonConditionResponseV1.class)
                                .toSingle())
                        .onErrorResumeNext(ex -> {
                            Single<CommonConditionResponseV1> resp;
                            // check if error is the Redis entry not found, if so return successful response
                            if (checkRouteDoesNotExist(ex)) {
                                resp = Single.just(new CommonConditionResponseV1().withData(
                                        new com.tracelink.dnp.pojos.common.conditionresponsev1.Data()
                                                .withIsConditionSuccess(true)));
                            } else {
                                resp = mapException(ex, CONDITION_HANDLER_EVENT, appName);
                            }
                            return resp;
                        }));
    }

    protected Single<TLObject> sendTransitionRx(TLObject data) {
        return getAppName(TRANSITION_HANDLER_EVENT)
                .flatMap(appName -> createTransitionEvent(appName, data)
                        .flatMap(this::sendMsg)
                        .flatMap(response -> Json.decodeValue(response.getRight(), CommonTransitionResponseV1.class)
                                .toSingle())
                        .onErrorResumeNext(ex -> {
                            Single<CommonTransitionResponseV1> resp;
                            // check if error is the Redis entry not found, if so return successful response
                            if (checkRouteDoesNotExist(ex)) {
                                resp = Single.just(new CommonTransitionResponseV1().withData(
                                        new com.tracelink.dnp.pojos.common.transitionresponsev1.Data()
                                                .withIsTransitionSuccess(true)));
                            } else {
                                resp = mapException(ex, TRANSITION_HANDLER_EVENT, appName);
                            }
                            return resp;
                        }));
    }

    /**
     * Checks if an exception means the route it tried to reach doesn't exist.
     *
     * @param ex Exception being thrown
     * @return true if the exception is a NotFoundException
     */
    private boolean checkRouteDoesNotExist(Throwable ex) {
        return ex instanceof NotFoundException;
    }

    /**
     * Overload to create an event using a custom header.
     */
    private Single<VertxEvent> createEvent(String topic,
                                           String appName,
                                           TLObject payload) {
        return Single.just(Optional.ofNullable(payload))
                .flatMap(header -> createHeaderInfo(topic, appName))
                .flatMap(this::createDeliveryOptions)
                .flatMap(options -> Single.fromCallable(() -> new VertxEvent(options, payload)))
                .doOnSuccess(vertxEvent -> logger.debug("Successfully created VertxEvent for: {} {}",
                        vertxEvent.prefix(), vertxEvent.topic()))
                .doOnError(ex -> logger.error("Failed to create event", ex));
    }

    /**
     * Overload to create an event using a custom header.
     */
    private Single<VertxEvent> createEvent(String topic,
                                           String appName,
                                           TLObject payload,
                                           Map<String, String> overrideHeadersMap) {
        return Single.just(Optional.ofNullable(payload))
                .flatMap(header -> createHeaderInfo(topic, appName, overrideHeadersMap))
                .flatMap(this::createDeliveryOptions)
                .flatMap(options -> Single.fromCallable(() -> new VertxEvent(options, payload)))
                .doOnSuccess(vertxEvent -> logger.debug("Successfully created VertxEvent for: {} {}",
                        vertxEvent.prefix(), vertxEvent.topic()))
                .doOnError(ex -> logger.error("Failed to create event", ex));
    }

    /**
     * Overload to create an event using a custom header.
     */
    private Single<VertxEvent> createEvent(String topic,
                                           String appName,
                                           TLObject payload,
                                           HeadersInternalRequestHeaderV2 headerV2) {
        return Single.just(Optional.ofNullable(payload))
                .flatMap(header -> createHeaderInfo(topic, appName, headerV2))
                .flatMap(this::createDeliveryOptions)
                .flatMap(options -> Single.fromCallable(() -> new VertxEvent(options, payload)))
                .doOnSuccess(vertxEvent -> logger.debug("Successfully created VertxEvent for: {} {}",
                        vertxEvent.prefix(), vertxEvent.topic()))
                .doOnError(ex -> logger.error("Failed to create event", ex));
    }

    /**
     * Overload to create an event using a custom header.
     */
    private Single<VertxEvent> createEvent(String topic,
                                           String appName,
                                           TLObject payload,
                                           HeadersInternalRequestHeaderV2 headerV2,
                                           Map<String, String> overrideHeadersMap) {
        return Single.just(Optional.ofNullable(payload))
                .flatMap(header -> createHeaderInfo(topic, appName, headerV2, overrideHeadersMap))
                .flatMap(this::createDeliveryOptions)
                .flatMap(options -> Single.fromCallable(() -> new VertxEvent(options, payload)))
                .doOnSuccess(vertxEvent -> logger.debug("Successfully created VertxEvent for: {} {}",
                        vertxEvent.prefix(), vertxEvent.topic()))
                .doOnError(ex -> logger.error("Failed to create event", ex));
    }

    private Single<VertxEvent> createEvent(String topic, String appName, String payload) {
        return Single.just(Optional.ofNullable(payload))
                .flatMap(header -> createHeaderInfo(topic, appName))
                .flatMap(this::createDeliveryOptions)
                .flatMap(options -> Single.fromCallable(() -> new VertxEvent(options, payload)))
                .doOnSuccess(vertxEvent -> logger.debug("Successfully created VertxEvent for: {} {}",
                        vertxEvent.prefix(), vertxEvent.topic()))
                .doOnError(ex -> logger.error("Failed to create event", ex));
    }

    private Single<VertxEvent> createEvent(String topic,
                                           String appName,
                                           String payload,
                                           Map<String, String> overrideHeadersMap) {
        return Single.just(Optional.ofNullable(payload))
                .flatMap(header -> createHeaderInfo(topic, appName, overrideHeadersMap))
                .flatMap(this::createDeliveryOptions)
                .flatMap(options -> Single.fromCallable(() -> new VertxEvent(options, payload)))
                .doOnSuccess(vertxEvent -> logger.debug("Successfully created VertxEvent for: {} {}",
                        vertxEvent.prefix(), vertxEvent.topic()))
                .doOnError(ex -> logger.error("Failed to create event", ex));
    }

    private Single<VertxEvent> createConditionEvent(String appName, TLObject payload) {
        return Single.fromCallable(() -> Optional.ofNullable(payload)
                .orElseThrow(() -> new BadRequestException(INVALID_EVENT)))
                .flatMap(event -> createHeaderInfoForCondition(appName, event))
                .flatMap(this::createDeliveryOptions)
                .flatMap(options -> Single.fromCallable(() -> new VertxEvent(options, payload)))
                .doOnSuccess(vertxEvent -> logger.debug("Successfully created VertxEvent for: {} {}",
                        vertxEvent.prefix(), vertxEvent.topic()))
                .doOnError(ex -> {
                    if (ex instanceof KeyNotFoundException || ex instanceof NotFoundException) {
                        logger.info("No condition event handlers");
                    } else {
                        logger.error("Failed to create condition event", ex);
                    }
                });
    }

    private Single<VertxEvent> createTransitionEvent(String appName, TLObject payload) {
        return Single.fromCallable(() -> Optional.ofNullable(payload)
                .orElseThrow(() -> new BadRequestException(INVALID_EVENT)))
                .flatMap(event -> createHeaderInfoForTransition(appName, event))
                .flatMap(this::createDeliveryOptions)
                .flatMap(options -> Single.fromCallable(() -> new VertxEvent(options, payload)))
                .doOnSuccess(vertxEvent -> logger.debug("Successfully created VertxEvent for: {} {}",
                        vertxEvent.prefix(), vertxEvent.topic()))
                .doOnError(ex -> {
                    if (ex instanceof KeyNotFoundException || ex instanceof NotFoundException) {
                        logger.info("No transition event handlers");
                    } else {
                        logger.error("Failed to create transition event", ex);
                    }
                });
    }

    private Single<Pair<HeadersInternalResponseHeaderV2, String>> sendMsg(VertxEvent event) {
        String address;
        if (PropertiesUtils.disableRouting()) {
            address = event.topic();
        } else if (event.prefix().startsWith(FORWARDING_SERVICE_COMMON_ADDR)) {
            address = event.prefix();
        } else {
            address = event.prefix() + event.topic();
        }

        JsonObject payload = Optional.ofNullable(event.payload()).orElse(new JsonObject());

        BiFunction<Throwable, Integer, Pair<Throwable, Integer>> zip = (ex, retryCount) -> {
            String msg = String.format("Failed to send event [%s] : %s: %s",
                    event.topic(), ex.getClass().getName(), ex.getMessage());
            logger.error(msg);
            if (retryCount >= EnvironmentUtils.getEventRetries()) {
                throw new TooManyRetriesException(ex);
            }
            return Pair.of(ex, retryCount);
        };

        return sendEvent(address, payload, event)
                .retryWhen(errors ->
                        errors.zipWith(Flowable.range(1, EnvironmentUtils.getEventRetries()), zip)
                                .flatMap(pair -> {
                                    if (pair.getLeft() instanceof ServiceTemporaryUnavailableException) {
                                        String metricAppName;
                                        if (PropertiesUtils.disableRouting()) {
                                            metricAppName = event.topic().split(":")[0];
                                        } else {
                                            metricAppName = event.prefix().replace(":", ".");
                                        }
                                        metricAppName = metricAppName.replace("-", "");

                                        EventBusMetrics.getInstance(moduleContext)
                                                .countRetry(metricAppName, pair.getRight());
                                        return Flowable.just("");
                                    } else {
                                        return Flowable.<String>error(pair.getLeft());
                                    }
                                })
                )
                .onErrorResumeNext(ex -> (ex instanceof PrefixNotFoundException)
                        ? Single.error(new NotFoundException(ex.getMessage(), ex))
                        : Single.error(ex));
    }

    private Single<Pair<HeadersInternalResponseHeaderV2, String>> sendEvent(
            String eventTopic, JsonObject payload, VertxEvent event) {
        return vertx.eventBus()
                .rxRequest(eventTopic, io.vertx.core.json.Json.encode(payload), event.deliveryOptions())
                .observeOn(Schedulers.io())
                .flatMap(this::getHeaderBodyFromMessage)
                .doOnSuccess(ign -> logger.trace("Successfully handled event: {}", event.topic()))
                .doOnError(e -> logger.trace("Failed to handle event: {}", event.topic(), e));
    }

    private Try<HeadersInternalResponseHeaderV2> transformExceptionOnError(HeadersInternalResponseHeaderV2 headers) {
        return Try.ofNullable(headers)
                .filter(h -> !h.getIsErr())
                .mapException(e -> errorUtils.convertHeaderToException(headers, logger));
    }

    private Single<Pair<HeadersInternalResponseHeaderV2, String>> getHeaderBodyFromMessage(Message<Object> msg) {
        return Json.decodeValue(msg.headers().get("headerJson"), HeadersInternalResponseHeaderV2.class)
                .flatMap(this::transformExceptionOnError)
                .map(header -> Pair.of(header, msg.body().toString()))
                .map(Single::just)
                .getOrElseGet(Single::error);
    }

    private <T> Single<T> mapException(Throwable ex, String eventName, String appName) {
        if (ex instanceof DnpException) {
            return Single.error(ex);
        } else if (ex instanceof ReplyException) {
            var replyException = (ReplyException) ex;
            String replyExMessage = replyException.getMessage();
            switch (replyException.failureType()) {
                case TIMEOUT: {
                    var splitMsg = replyExMessage.split("\\. ");
                    var details = splitMsg[1].split(", repliedAddress: ");
                    var msg = String.format("[%s] %s", details[1], splitMsg[0]);
                    return Single.error(new GatewayTimeoutException(msg));
                }
                case NO_HANDLERS: {
                    HeadersInternalRequestHeaderV2 eventHeader = utils.createHeaderV2(header, appName, eventName);
                    return prefixLookupManager.hasEventRoute(eventHeader, logger)
                            .flatMap(found -> found
                                    ? Single.error(new ServiceTemporaryUnavailableException(replyExMessage))
                                    : Single.error(new NotFoundException(replyExMessage)));
                }
                case RECIPIENT_FAILURE:
                default:
                    return Single.error(new BadRequestException(replyExMessage, ex));
            }
        } else if (ex instanceof TooManyRetriesException) {
            return Single.error(new ServiceTemporaryUnavailableException(ex.getMessage(), ex));
        } else {
            String msg = "Failed to send event [" + eventName + "]";
            if (StringUtils.isNotEmpty(appName)) {
                msg += " to [" + appName + "]";
            }

            return (ex instanceof KeyNotFoundException)
                    ? Single.error(new NotFoundException(msg, ex))
                    : Single.error(new InternalServerErrorException(msg, ex));
        }
    }

    private static String id(HeadersInternalRequestHeaderV2 headerArg) {
        StringBuilder sb = new StringBuilder();
        sb.append(HeadersInternalRequestHeaderV2.class.getName())
                .append('@')
                .append(Integer.toHexString(System.identityHashCode(headerArg)));
        return sb.toString();
    }

    /**
     * Creates a header from the topic.
     *
     * @param topic   - The topic.
     * @param appName - application name.
     * @return Single of HeaderInfo
     */
    protected Single<HeaderInfo> createHeaderInfo(String topic, String appName) {
        HeadersInternalRequestHeaderV2 eventHeader = utils.createHeaderV2(header, appName, topic);
        logger.debug("Created header address {}:{} [{}:{}]", appName, topic, id(header), id(eventHeader));
        return getPrefixHeader(eventHeader,
                (pair) -> getHeaderInfo(pair, topic, appName),
                (prefix) -> getHeaderInfo(Pair.of(eventHeader, prefix), topic, appName)
        );
    }

    /**
     * Creates a header from the topic.
     *
     * @param topic   - The topic.
     * @param appName - application name.
     * @return Single of HeaderInfo
     */
    protected Single<HeaderInfo> createHeaderInfo(String topic,
                                                  String appName,
                                                  Map<String, String> overrideHeadersMap) {
        HeadersInternalRequestHeaderV2 eventHeader = EventUtils.overrideInternalRequestHeaders(
                utils.createHeaderV2(header, appName, topic), overrideHeadersMap);
        logger.debug("Created header address {}:{} [{}:{}]", appName, topic, id(header), id(eventHeader));
        return getPrefixHeader(eventHeader,
                (pair) -> getHeaderInfo(pair, topic, appName),
                (prefix) -> getHeaderInfo(Pair.of(eventHeader, prefix), topic, appName)
        );
    }

    /**
     * Creates a header from the topic and a supplied internal header.
     *
     * @param topic   - The topic.
     * @param appName - application name.
     * @return Single of HeaderInfo
     */
    protected Single<HeaderInfo> createHeaderInfo(String topic,
                                                  String appName,
                                                  HeadersInternalRequestHeaderV2 headerV2) {
        HeadersInternalRequestHeaderV2 eventHeader = utils.createHeaderV2(headerV2, appName, topic);
        logger.debug("Created header address {}:{} [{}:{}]", appName, topic, id(headerV2), id(eventHeader));
        return getPrefixHeader(eventHeader,
                (pair) -> getHeaderInfo(pair, topic, appName),
                (prefix) -> getHeaderInfo(Pair.of(eventHeader, prefix), topic, appName)
        );
    }

    /**
     * Creates a header from the topic and a supplied internal header.
     *
     * @param topic   - The topic.
     * @param appName - application name.
     * @return Single of HeaderInfo
     */
    protected Single<HeaderInfo> createHeaderInfo(String topic,
                                                  String appName,
                                                  HeadersInternalRequestHeaderV2 headerV2,
                                                  Map<String, String> overrideHeadersMap) {
        HeadersInternalRequestHeaderV2 eventHeader = EventUtils.overrideInternalRequestHeaders(
                utils.createHeaderV2(headerV2, appName, topic), overrideHeadersMap);
        logger.debug("Created header address {}:{} [{}:{}]", appName, topic, id(headerV2), id(eventHeader));
        return getPrefixHeader(eventHeader,
                (pair) -> getHeaderInfo(pair, topic, appName),
                (prefix) -> getHeaderInfo(Pair.of(eventHeader, prefix), topic, appName)
        );
    }

    /**
     * Creates a header using the eventName, but uses a topic of fromState:toState:objectType to get the prefix.
     *
     * @param topic     - fromState:toState:objectType
     * @param appName   - application name
     * @param eventName - name of the event
     * @return Single of HeaderInfo
     */
    protected Single<HeaderInfo> createHeaderInfoUsingAlteredPrefixKey(String topic, String appName, String eventName) {
        HeadersInternalRequestHeaderV2 eventHeaderForPrefix = utils.createHeaderV2(header, appName, topic);
        HeadersInternalRequestHeaderV2 eventHeader = utils.createHeaderV2(header, appName, eventName);
        logger.debug("Created header using altered key {}:{} [{}:{}]", appName, topic, id(header), id(eventHeader));
        return getPrefixHeader(eventHeaderForPrefix,
                (pair) -> getAlteredHeaderInfo(pair, eventHeader, topic, appName, eventName),
                (prefix) -> getAlteredHeaderInfo(Pair.of(eventHeaderForPrefix, prefix), eventHeader, topic, appName,
                        eventName)
        );
    }

    /**
     * Creates header information for a condition event.
     *
     * @param appName - application name
     * @param payload - payload of a condition event
     * @return Single of HeaderInfo
     */
    private Single<HeaderInfo> createHeaderInfoForCondition(String appName, TLObject payload) {
        return Single.fromCallable(() -> {
            CommonConditionV1 condition = (CommonConditionV1) payload;
            return String.join(":", "condition",
                    condition.getData().getFromState().getBaseState(),
                    condition.getData().getToState().getBaseState(),
                    condition.getData().getObjectType());
        }).flatMap(topic -> createHeaderInfoUsingAlteredPrefixKey(topic, appName, CONDITION_HANDLER_EVENT))
                .onErrorResumeNext(ex -> {
                    if (ex instanceof PrefixNotFoundException) {
                        return Single.error(ex);
                    } else {
                        return Single.error(new BadRequestException(INVALID_EVENT, ex));
                    }
                });
    }

    /**
     * Creates header information for a transition event.
     *
     * @param appName - application name
     * @param payload - payload of a transition event
     * @return Single of HeaderInfo
     */
    private Single<HeaderInfo> createHeaderInfoForTransition(String appName, TLObject payload) {
        return Single.fromCallable(() -> {
            CommonTransitionV1 transition = (CommonTransitionV1) payload;
            return String.join(":", "transition",
                    transition.getData().getFromState().getBaseState(),
                    transition.getData().getToState().getBaseState(),
                    transition.getData().getObjectType());
        }).flatMap(topic -> createHeaderInfoUsingAlteredPrefixKey(topic, appName, TRANSITION_HANDLER_EVENT))
                .onErrorResumeNext(ex -> {
                    if (ex instanceof PrefixNotFoundException) {
                        return Single.error(ex);
                    } else {
                        return Single.error(new BadRequestException(INVALID_EVENT, ex));
                    }
                });
    }

    private Single<TopicAndDeliveryOptions> createDeliveryOptions(HeaderInfo header) {
        return Single.fromCallable(() -> {
            String topic = header.topic();
            String json = header.header();
            String prefix = header.prefix();
            var eventHeaders = io.vertx.reactivex.core.MultiMap.caseInsensitiveMultiMap()
                    .add(EVENT_HEADER_FIELD, json)
                    .add(HEADER_VERSION_FIELD, Long.toString(header.headerVersion()));
            DeliveryOptions options = new DeliveryOptions().setHeaders(eventHeaders.getDelegate());
            return new TopicAndDeliveryOptions(topic, prefix, options);
        });
    }

    private Single<HeaderInfo> getPrefixHeader(HeadersInternalRequestHeaderV2 headerV2,
                                               Function<Pair<HeadersInternalRequestHeaderV2, String>,
                                                       HeaderInfo> mapper,
                                               Function<String,
                                                       HeaderInfo> localMapper) {
        if (PropertiesUtils.disableRouting()) {
            return Single.fromCallable(() -> localMapper.apply(StringUtils.EMPTY))
                    .doOnError(error -> logger.error("Local routing failed", error));
        } else {
            return prefixLookupManager.resolveTlRegionPrefixViaRedis(headerV2, logger)
                    .onErrorResumeNext(ex -> {
                        if (ex instanceof NotFoundException) {
                            // In home region of owner already or owner is Prometheus, bypass NOS lookup
                            return Single.error(new NotFoundException("Bypassing NOS home region lookup.", ex));
                        } else { // call out to NOS to try to retrieve TL Region and populate Redis
                            return resolveTlRegionPrefixViaNos(headerV2);
                        }
                    })
                    .onErrorResumeNext(ex -> prefixLookupManager.resolvePrefix(headerV2, logger))
                    .onErrorResumeNext(ex -> prefixLookupManager.resolveOlympusPrefix(headerV2, logger))
                    .doOnSuccess(headerAndPrefix -> logger.debug("Resolved prefix: " + headerAndPrefix.getRight()))
                    .onErrorResumeNext(ex -> {
                        HeaderContextV2 headerContextV2 = headerV2.getContext();
                        String exceptionMessage = String.format(
                                FAILED_TO_RESOLVE_PREFIX
                                        + " for topic=[%s], app=[%s], owner=[%s], contextualOwner=[%s]",
                                headerV2.getEventName(), headerContextV2.getAppName(), headerContextV2.getOwnerId(),
                                headerV2.getContextualOwner());
                        logger.trace(exceptionMessage, ex);
                        return Single.error(new PrefixNotFoundException(exceptionMessage, ex));
                    })
                    .map(mapper);
        }
    }

    /**
     * Special call to Network Objects Server to resolve the TL Region during prefix lookup if needed.
     * Will trigger another round of prefix lookup, but further calls to get the TL region from NOS will be skipped.
     */
    private Single<Pair<HeadersInternalRequestHeaderV2, String>> resolveTlRegionPrefixViaNos(
            HeadersInternalRequestHeaderV2 headerV2) {

        String ownerId = headerV2.getContext().getOwnerId();
        NetworkAdministrationGetTlRegionV1 request = new NetworkAdministrationGetTlRegionV1()
                .withCompanyId(ownerId);

        // Set ownerId in new header to Prometheus ID to bypass region check of prefix lookup for NOS call
        HeadersInternalRequestHeaderV2 modifiedHeader =
                utils.createHeaderV2(headerV2, NETWORK_ADMIN_APP_NAME, GET_TL_REGION_EVENT_NAME);
        modifiedHeader.getContext().setOwnerId(GlobalConstants.PROMETHEUS_OWNER_ID);

        return sendRx(GET_TL_REGION_EVENT_NAME, NETWORK_ADMIN_APP_NAME, request,
                NetworkAdministrationGetTlRegionResponseV1.class, modifiedHeader)
                .doOnSuccess(resp -> logger.debug("Retrieved TL Region from NOS: " + resp.getTlRegion()))
                .flatMap(this::checkIfCurrentRegion)
                .map(NetworkAdministrationGetTlRegionResponseV1::getTlRegion)
                .map(EventUtils::formatFwdPrefix)
                .map(prefix -> Pair.of(headerV2, prefix))
                .doOnError(ex -> logger.debug(
                        "Failed to retrieve TL Region from NOS, will look for routes locally.", ex));
    }

    private Single<NetworkAdministrationGetTlRegionResponseV1> checkIfCurrentRegion(
            NetworkAdministrationGetTlRegionResponseV1 response) {

        String headerTlRegion = response.getTlRegion();
        String currentAwsRegion = (String) moduleContext.getConfigMap().get(REGION_CONFIG_KEY);

        if (StringUtils.isAnyEmpty(headerTlRegion, currentAwsRegion)) {
            String message = String.format(
                    "TL Region in NOS response or AWS Region in config is empty. Config: %s, NOS Resp: %s",
                    currentAwsRegion, headerTlRegion);
            logger.warn(message);
            return Single.error(new NotFoundException(message));
        }
        String tlRegionNotFoundMessage = "Current TL Region not found.";
        return prefixLookupManager.getTlRegionFromRedis(currentAwsRegion, logger)
                .flatMap(currentTlRegion -> {
                    if (StringUtils.isEmpty(currentTlRegion)) {
                        logger.warn(tlRegionNotFoundMessage);
                        return Single.error(new NotFoundException(tlRegionNotFoundMessage));
                    } else {
                        return currentTlRegion.equals(headerTlRegion)
                                ? Single.error(new NotFoundException(
                                "Company is homed in current region, will check for local event routes."))
                                : Single.just(response);
                    }
                });
    }

    private HeaderInfo getHeaderInfo(Pair<HeadersInternalRequestHeaderV2, String> pair, String topic, String appName) {
        var hdr = pair.getKey();
        var prefix = pair.getValue();
        logger.debug("Created header with prefix {}:{} [{}:{}]", appName, topic, prefix, id(hdr));
        String decodedHeader = Json.encode(hdr).orElse(StringUtils.EMPTY);
        logger.trace("Decoded create header [{}]: {}", id(hdr), decodedHeader);
        return new HeaderInfo(pair.getKey().getEventName(),
                decodedHeader,
                hdr.getHeaderVersion(),
                hdr.getContext().getAppName(),
                hdr.getContextualOwner(),
                prefix);
    }

    private HeaderInfo getAlteredHeaderInfo(
            Pair<HeadersInternalRequestHeaderV2, String> pair,
            HeadersInternalRequestHeaderV2 eventHeader,
            String topic, String appName, String eventName) {
        logger.debug("Created header using altered prefix {}:{} [{}:{}]", appName, topic, pair, id(pair.getKey()));
        String decodedHeader = Json.encode(eventHeader).orElse(StringUtils.EMPTY);
        logger.trace("Decoded altered prefix header [{}]: {}", id(pair.getKey()), decodedHeader);
        return new HeaderInfo(eventName,
                decodedHeader,
                eventHeader.getHeaderVersion(),
                eventHeader.getContext().getAppName(),
                eventHeader.getContextualOwner(),
                pair.getValue());
    }
}
