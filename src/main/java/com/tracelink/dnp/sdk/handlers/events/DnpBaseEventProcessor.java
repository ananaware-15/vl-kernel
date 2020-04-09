package com.tracelink.dnp.sdk.handlers.events;

import com.jayway.jsonpath.Configuration;
import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.ParseContext;
import com.jayway.jsonpath.spi.json.JacksonJsonProvider;
import com.jayway.jsonpath.spi.mapper.JacksonMappingProvider;
import com.tracelink.dnp.api.TLObject;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.configuration.BusinessContextConfiguration;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.exceptions.HandlerException;
import com.tracelink.dnp.sdk.handlers.events.impl.DnpIntermediateRequest;
import com.tracelink.dnp.sdk.logging.ContextKeys;
import com.tracelink.dnp.sdk.utils.ErrorHandlingUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.TypeReferenceWrapper;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.reactivex.disposables.Disposable;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import io.vertx.reactivex.core.eventbus.Message;
import io.vertx.reactivex.core.eventbus.MessageConsumer;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutorService;

public abstract class DnpBaseEventProcessor<T extends TLObject, V extends TLObject> {

    private static final ParseContext PARSE_CONTEXT;

    static {
        Configuration jpConfig = Configuration.builder()
                .jsonProvider(new JacksonJsonProvider())
                .mappingProvider(new JacksonMappingProvider())
                .build();

        PARSE_CONTEXT = JsonPath.using(jpConfig);
    }

    protected final ExecutorService threadPool;
    protected final Vertx vertx;
    protected TypeReferenceWrapper<T> requestClass;
    protected TypeReferenceWrapper<V> responseClass;

    private final EventBus eventBus;
    private final WorldviewClientsCache wvClients;
    private final JsonObject moduleConfig;
    private final EventUtils eventUtils;
    private final ErrorHandlingUtils exceptionUtils;
    private final BusinessContextConfiguration businessContextCfg;
    private final PropertiesUtils propertiesUtils = new PropertiesUtils();

    private final String className;
    private ContextLogger defaultLogger;
    private Disposable consumerDisposable;
    private String prefix;

    DnpBaseEventProcessor(Vertx vertx,
                          ExecutorService threadPool,
                          JsonObject moduleConfig,
                          String licensePlate) {
        this.vertx = vertx;
        this.threadPool = threadPool;
        this.className = getClass().getSimpleName();
        this.wvClients = WorldviewClientsCache.getInstance();
        this.eventBus = vertx.eventBus();
        this.moduleConfig = JsonObject.of(moduleConfig.getMap());
        this.defaultLogger = createLogger(licensePlate);
        this.eventUtils = new EventUtils(vertx, defaultLogger);
        this.exceptionUtils = new ErrorHandlingUtils(defaultLogger);

        String path = "logging." + ContextKeys.BUSINESS_CONTEXT;
        businessContextCfg = Try.of(() -> moduleConfig.at(path, BusinessContextConfiguration.class))
                .filter(Objects::nonNull)
                .getOrElseGet(ex -> {
                    if (!(ex instanceof NoSuchElementException)) {
                        defaultLogger.error("Failed to parse logging.businessContext config", ex);
                    }
                    return new BusinessContextConfiguration();
                });

    }

    DnpBaseEventProcessor<T, V> withPrefix(String prefix) {
        this.prefix = prefix;
        return this;
    }

    /**
     * Get processor prefix.
     *
     * @return Processor prefix
     */
    public String getPrefix() {
        return prefix;
    }

    /**
     * Register events with the event bus.
     *
     * @return Single of MessageConsumer
     */
    public Single<MessageConsumer<String>> register() {
        return registerTry().map(Single::just).getOrElseGet(Single::error);
    }

    /**
     * Unregister with the event bus.
     *
     * @return Completable
     */
    public Completable unregister() {
        return Completable.fromAction(() -> this.consumerDisposable.dispose());
    }

    protected abstract String getLoggerName();

    private ContextLogger createLogger(String licensePlate) {
        return Utils.createLogger(vertx, "default", "startup", "prometheus",
                DnpBaseEventProcessor.class, licensePlate);
    }

    private ContextLogger createLogger(HeadersInternalRequestHeaderV2 headers) {
        return Utils.createLogger(vertx, headers.getDataspace(), headers.getEventName(),
                headers.getContext().getOwnerId(), getLoggerName(), headers.getLicensePlate());
    }

    private Try<MessageConsumer<String>> registerTry() {
        return getAnnotationInformation()
                .map(annotationInfo -> {
                    String topic = annotationInfo.input();
                    String replyTopic = annotationInfo.output();

                    String addressFQN = prefix + topic;
                    final MessageConsumer<String> consumer;
                    final String address;
                    if (!propertiesUtils.disableRouting()) {
                        defaultLogger.info("prefix is {}, topic is {}, the FQN is {}", prefix, topic, addressFQN);
                        address = addressFQN;
                    } else {
                        defaultLogger.info("Disabled routing, the FQN is {}", topic);
                        address = topic;
                    }

                    consumer = eventBus.consumer(address);
                    consumerDisposable = consumer
                            .toObservable()
                            .flatMapCompletable(request -> processEvent(request, topic, replyTopic))
                            .subscribe(this::handleOnComplete, ex -> logExceptionForConsumer(ex, consumer));
                    defaultLogger.info("Registered event handler [{}]", topic);

                    return consumer;
                })
                .recoverWith(ex -> {
                    String msg = "Error while getting annotation information";
                    defaultLogger.error(msg, ex);
                    return Try.failure(new InternalServerErrorException(msg, ex));
                });
    }

    protected abstract Try<TLHandler> getAnnotationInformation(AnnotationProcessor processor);

    private Try<TLHandler> getAnnotationInformation() {
        return Try.of(() -> new AnnotationProcessor(this.getClass().getClassLoader()))
                .flatMap(this::getAnnotationInformation);
    }

    private void handleOnComplete() {
        defaultLogger.debug("Closing EventConsumer");
    }

    private void logExceptionForConsumer(Throwable ex, MessageConsumer<String> consumer) {
        defaultLogger.error("Something went wrong with handler {" + consumer.address() + "}", ex);
    }

    private Completable processEvent(Message<String> request, String topic, String replyTopic) {
        var extractedRequest = extractHeadersAndBuildContext(request, topic);
        if (extractedRequest.isFailure()) {
            defaultLogger.error("Error while extracting header information", extractedRequest.getCause());
            return Completable.error(extractedRequest.getCause());
        }

        // TODO rest of the stuff

        return Completable.complete();
    }

    private Try<DnpIntermediateRequest<String>> extractHeadersAndBuildContext(Message<String> event, String topic) {
        return eventUtils.getHeadersFromEB(event)
                .flatMap(headerV2 -> createIntermediateRequest(event, headerV2, topic));
    }

    private Try<DnpIntermediateRequest<String>> createIntermediateRequest(Message<String> event,
                                                                          HeadersInternalRequestHeaderV2 headers,
                                                                          String topic) {
        return Try.ofNullable(event)
                .map(Message::body)
                .onFailure(ex -> defaultLogger.error("Message has no body for topic: " + topic, ex))
                .mapException(ex -> new RuntimeException("Invalid event received: " + event.toString()))
                .map(payload -> Pair.of(buildContext(headers), payload))
                .flatMap(pair -> doesTopicMatch(pair, event, topic))
                .flatMap(pair -> buildRequest(pair, event));
    }

    protected abstract TLContext buildContext(JsonObject moduleConfig,
                                              HeadersInternalRequestHeaderV2 headers,
                                              ContextLogger logger);

    private TLContext buildContext(HeadersInternalRequestHeaderV2 headers) {
        ContextLogger logger = createLogger(headers);
        this.defaultLogger = createLogger(headers.getLicensePlate());
        return buildContext(moduleConfig, headers, logger);
    }

    private Try<Pair<TLContext, String>> doesTopicMatch(Pair<TLContext, String> contextPayload,
                                                        Message<String> event,
                                                        String topic) {
        return Try.ofNullable(contextPayload.getLeft().headers().event())
                .map(EventHeaders::eventTopic)
                .filter(eventTopic -> StringUtils.isNoneEmpty(eventTopic) && eventTopic.equals(topic))
                .map(x -> contextPayload)
                .recover(ex -> handleMismatchedTopic(contextPayload, event, topic));
    }

    private Try<DnpIntermediateRequest<String>> buildRequest(Pair<TLContext, String> contextPayload,
                                                             Message<String> event) {
        return Try.of(() -> DnpIntermediateRequest.<String>builder()
                .withEvent(event)
                .withHandlerContext(contextPayload.getLeft())
                .withPayload(contextPayload.getRight())
                .build());
    }

    private Pair<TLContext, String> handleMismatchedTopic(Pair<TLContext, String> contextPayload,
                                                          Message<String> event,
                                                          String topic) throws HandlerException {
        throw Optional.ofNullable(contextPayload.getLeft().headers().event())
                .map(EventHeaders::eventTopic)
                .filter(StringUtils::isNotEmpty)
                .map(eventTopic -> {
                    String errMsg = className + " can not handle event '" + eventTopic + "': Failed to match topic";
                    contextPayload.getLeft().log().warn(errMsg);
                    return exceptionUtils.createDnpError(new BadRequestException(errMsg), event, topic);
                })
                .orElseGet(() -> {
                    String errMsg = className + "cannot handle event with no type";
                    contextPayload.getLeft().log().warn(errMsg);
                    return exceptionUtils.createDnpError(new BadRequestException(errMsg), event, topic);
                });
    }
}
