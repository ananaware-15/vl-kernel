package com.tracelink.dnp.sdk.graal;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.common.pubsub.CommonTopics;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.polyglot.ApplicationCoordinator;
import com.tracelink.dnp.polyglot.ApplicationEntitySet;
import com.tracelink.dnp.polyglot.ContextPoolType;
import com.tracelink.dnp.polyglot.EngineDebugOptions;
import com.tracelink.dnp.polyglot.pubsub.PolyglotTopics;
import com.tracelink.dnp.polyglot.pubsub.messages.ContextPoolCreatedMessage;
import com.tracelink.dnp.sdk.appregister.ConditionEventScanRecord;
import com.tracelink.dnp.sdk.appregister.EventScanRecord;
import com.tracelink.dnp.sdk.appregister.MessageScanRecord;
import com.tracelink.dnp.sdk.appregister.TLAppScannerResults;
import com.tracelink.dnp.sdk.appregister.TransitionEventScanRecord;
import com.tracelink.dnp.sdk.context.js.DnpContextJs;
import com.tracelink.dnp.sdk.models.moduledef.HandlerInfo;
import com.tracelink.dnp.sdk.utils.TitleBanner;
import com.tracelink.dnp.systemdebug.js.remotedebug.RemoteDebugConfig;
import com.tracelink.dnp.systemdebug.js.remotedebug.RemoteDebugController;
import com.tracelink.dnp.systemdebug.js.remotedebug.RemoteDebugInfo;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.exceptions.CompositeException;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

public class DebugControllerImpl implements RemoteDebugController {

    static final int INITIAL_DEBUG_PORT = 3000;
    private static final int MAX_DEBUG_PORT = 7900;
    private static final AtomicInteger DEBUG_PORT = new AtomicInteger(INITIAL_DEBUG_PORT);

    private final DnpContextJs context;
    private final ApplicationCoordinator coordinator;
    private final ApplicationEntitySet appEntities;
    private final VerticleMessenger messenger;
    private final TLAppScannerResults scannerResults;
    private final String appConfigSubId;
    private final String poolCreateSubId;
    private final String invalCacheSubId;
    private JsContextOptions currentContextOptions = null;
    private CountDownLatch poolCreateLatch = null;
    private boolean isDebugEnabled = false;

    private DebugControllerImpl(Builder builder) {
        this.context = builder.context;
        this.coordinator = builder.coordinator;
        this.appEntities = builder.appEntities;
        this.messenger = builder.messenger;
        this.scannerResults = builder.scannerResults;
        this.appConfigSubId = messenger.subscribe(CommonTopics.APP_CONFIG_CHANGE, this::onConfigChange);
        this.poolCreateSubId = messenger.subscribe(PolyglotTopics.CONTEXT_POOL_CREATED, this::onPoolCreate);
        this.invalCacheSubId =
                messenger.subscribe(PolyglotTopics.FILE_CACHED_INVALIDATED, this::onFileCacheInvalidated);

        processConfigChange(builder.config);
    }

    /**
     * Update the remote debug configuration.
     *
     * @param config - Configuration to update to
     * @param logger - Context logger
     * @return Information about the remote debugging session
     */
    @Override
    public Single<RemoteDebugInfo> updateConfig(RemoteDebugConfig config, ContextLogger logger) {

        // Check if the requested configuration is different from the current one
        if (config.isDebugEnabled() && isDebugEnabled) {
            return Single.error(new BadRequestException("JavaScript debugging is already enabled"));
        } else if (!config.isDebugEnabled() && !isDebugEnabled) {
            return Single.error(new BadRequestException("JavaScript debugging is not active"));
        }

        AtomicReference<List<String>> allHandlers = new AtomicReference<>();
        Single<EngineDebugOptions> engineDebugOptions = config.isDebugEnabled()
                ? parseConfigRequest(config, logger).doOnSuccess(allHandlers::set).flatMap(this::createDebugOptions)
                : Single.just(EngineDebugOptions.empty());

        return engineDebugOptions.flatMap(options -> publishEngineDebugOptions(options, logger))
                .flatMap(this::convertEngineDebugOptionsToRemoteDebugInfo)
                .doOnSuccess(info -> {
                    isDebugEnabled = info.getPort() > 0;
                    if (isDebugEnabled) {
                        TitleBanner.logAlert(logger, "JAVASCRIPT DEBUGGING ENABLED");
                        logger.info("JavaScript debugging enabled with the options port=[{}] path=[{}] handlers={}",
                                info.getPort(), info.getPath(), allHandlers.get());
                    } else {
                        TitleBanner.logAlert(logger, "JAVASCRIPT DEBUGGING DISABLED");
                    }
                });
    }

    /**
     * Shutdown the controller.
     */
    public void shutdown() {
        messenger.unsubscribe(appConfigSubId);
        messenger.unsubscribe(poolCreateSubId);
        messenger.unsubscribe(invalCacheSubId);
    }

    /**
     * Convert from RemoteDebugConfig (with individual events, messages, conditions, and transitions)
     * to a list of filenames.
     *
     * @param config - RemoteDebugConfig
     * @return List of filenames
     */
    @SuppressWarnings("UnstableApiUsage")
    private Single<List<String>> parseConfigRequest(RemoteDebugConfig config, ContextLogger logger) {
        Single<List<String>> events = Observable.fromIterable(config.getEvents())
                .map(this::getFileNameByEventHandler)
                .toList();

        Single<List<String>> messages = Observable.fromIterable(config.getMessages())
                .map(this::getFileNameByMessageHandler)
                .toList();

        Single<List<String>> conditions = Observable.fromIterable(config.getConditions())
                .map(this::getFileNameByConditionHandler)
                .toList();

        Single<List<String>> transitions = Observable.fromIterable(config.getTransitions())
                .map(this::getFileNameByTransitionHandler)
                .toList();

        return Single.mergeDelayError(Lists.newArrayList(events, messages, conditions, transitions))
                .flatMapIterable(items -> items)
                .distinct()
                .toList()
                .onErrorResumeNext(ex -> handleParseConfigError(ex, logger));
    }

    private String getFileNameByEventHandler(String eventName) throws BadRequestException {
        var filename = scannerResults.getEventHandlers().stream()
                .map(EventScanRecord.class::cast)
                .map(EventScanRecord::getHandlerInfo)
                .filter(info -> info.getInput().equalsIgnoreCase(eventName))
                .map(HandlerInfo::getHandler)
                .findFirst();

        if (filename.isPresent()) {
            return filename.get();
        } else {
            String msg = String.format("No handler found for event [%s]", eventName);
            throw new BadRequestException(msg);
        }
    }

    private String getFileNameByMessageHandler(RemoteDebugConfig.MessageHandler handler) throws BadRequestException {
        var filename = scannerResults.getMessageHandlers().stream()
                .map(MessageScanRecord.class::cast)
                .map(MessageScanRecord::getHandlerInfo)
                .filter(info -> info.getMessageType().equalsIgnoreCase(handler.getMessageType())
                        && info.getMessageService().equalsIgnoreCase(handler.getMessageService()))
                .map(HandlerInfo::getHandler)
                .findFirst();

        if (filename.isPresent()) {
            return filename.get();
        } else {
            String msg = String.format("No handler found for messageType [%s] with messageService [%s]",
                    handler.getMessageType(), handler.getMessageService());
            throw new BadRequestException(msg);
        }
    }

    private String getFileNameByConditionHandler(RemoteDebugConfig.ConditionTransitionHandler handler)
            throws BadRequestException {

        var filename = scannerResults.getConditionHandlers().stream()
                .map(ConditionEventScanRecord.class::cast)
                .map(ConditionEventScanRecord::getHandlerInfo)
                .filter(info -> info.getFromState().equalsIgnoreCase(handler.getFromState())
                        && info.getToState().equalsIgnoreCase(handler.getToState())
                        && info.getObjectType().equalsIgnoreCase(handler.getObjectType()))
                .map(HandlerInfo::getHandler)
                .findFirst();

        if (filename.isPresent()) {
            return filename.get();
        } else {
            String msg = String.format(
                    "No handler found for condition fromState [%s] and toState [%s] with objectType [%s]",
                    handler.getFromState(), handler.getToState(), handler.getObjectType());
            throw new BadRequestException(msg);
        }
    }

    private String getFileNameByTransitionHandler(RemoteDebugConfig.ConditionTransitionHandler handler)
            throws BadRequestException {

        var filename = scannerResults.getTransitionHandlers().stream()
                .map(TransitionEventScanRecord.class::cast)
                .map(TransitionEventScanRecord::getHandlerInfo)
                .filter(info -> info.getFromState().equalsIgnoreCase(handler.getFromState())
                        && info.getToState().equalsIgnoreCase(handler.getToState())
                        && info.getObjectType().equalsIgnoreCase(handler.getObjectType()))
                .map(HandlerInfo::getHandler)
                .findFirst();

        if (filename.isPresent()) {
            return filename.get();
        } else {
            String msg = String.format(
                    "No handler found for transition fromState [%s] and toState [%s] with objectType [%s]",
                    handler.getFromState(), handler.getToState(), handler.getObjectType());
            throw new BadRequestException(msg);
        }
    }

    private Single<List<String>> handleParseConfigError(Throwable ex, ContextLogger logger) {
        if (ex instanceof CompositeException) {
            logger.error("Multiple errors occurred while parsing config", ex);
            return Single.error(new BadRequestException("Multiple errors occurred while parsing config", ex));
        } else if (ex instanceof BadRequestException) {
            logger.error("Error occurred while parsing config", ex);
            return Single.error(ex);
        } else {
            return Single.error(new BadRequestException("Error occurred while parsing config", ex));
        }
    }

    private Single<EngineDebugOptions> createDebugOptions(List<String> handlers) {
        return Single.fromCallable(() -> {
            if (handlers.isEmpty()) {
                return EngineDebugOptions.empty();
            } else {
                String path = uuid().replaceAll("-", "");
                int port = DEBUG_PORT.getAndIncrement();
                if (port > MAX_DEBUG_PORT) {
                    DEBUG_PORT.compareAndSet(port, INITIAL_DEBUG_PORT);
                }

                return new EngineDebugOptions()
                        .withInspect(String.valueOf(port))
                        .withPath(path)
                        .withDebugHandlers(handlers);
            }
        });
    }

    private Single<EngineDebugOptions> publishEngineDebugOptions(EngineDebugOptions options,
                                                                 ContextLogger logger) {
        return Single.fromCallable(() -> {
            // If we are turning debugging on, wait for the pool to be created
            poolCreateLatch = options.isDebugEnabled() ? new CountDownLatch(1) : null;

            JsonObject msgData = JsonObject.mapFrom(options).orElse(new JsonObject());
            messenger.publish(PolyglotTopics.REMOTE_DEBUG_CONFIG_CHANGE, msgData);

            // Wait for the pool to be created before returning
            if (poolCreateLatch != null) {
                try {
                    boolean success = poolCreateLatch.await(15, TimeUnit.SECONDS);
                    if (!success) {
                        logger.warn("Timed out waiting for pool to be created");
                    }
                } catch (InterruptedException ex) {
                    logger.error("Interrupted while waiting for pool to be created", ex);
                }
                poolCreateLatch = null;
            }

            return options;
        });
    }

    private Single<RemoteDebugInfo> convertEngineDebugOptionsToRemoteDebugInfo(EngineDebugOptions options) {
        return Single.fromCallable(() -> {
            int port = 0;
            String inspect = options.getInspect();
            if (StringUtils.isNotEmpty(inspect)) {
                if (inspect.contains(":")) {
                    inspect = inspect.substring(inspect.indexOf(":") + 1);
                }
                port = Integer.parseInt(inspect);
            }

            return new RemoteDebugInfo(options.getPath(), port);
        });
    }

    /**
     * Notification that the app config has changed.
     *
     * @param data - New configuration
     * @return Completable
     */
    private Completable onConfigChange(JsonObject data) {
        return Completable.fromAction(() -> processConfigChange(data));
    }

    private void processConfigChange(JsonObject data) {
        JsContextOptions contextOptions = new JsConfigOptions(data.getMap()).getContextOptions();
        if (!contextOptions.equals(currentContextOptions)) {
            JsonObject.mapFrom(contextOptions).onSuccess(options -> {
                this.currentContextOptions = contextOptions;
                if (contextOptions.isDebugEnabled()) {
                    TitleBanner.logAlert(context.log(), "JAVASCRIPT DEBUGGING ENABLED");
                    context.log().info("JavaScript debugging enabled with the options port=[{}] path=[{}] handlers={}",
                            contextOptions.getInspect(), contextOptions.getInspectPath(), contextOptions.getHandlers());
                }

                messenger.publish(PolyglotTopics.REMOTE_DEBUG_CONFIG_CHANGE, options);
            });
        }
    }

    private Completable onPoolCreate(JsonObject data) {
        return Maybe.just(data)
                .map(ContextPoolCreatedMessage::fromData)
                .filter(message -> message.getPoolType() == ContextPoolType.DEBUG)
                .flatMapCompletable(ign -> performNOOPs())
                .andThen(Completable.fromAction(() ->
                        Optional.ofNullable(poolCreateLatch).ifPresent(CountDownLatch::countDown)));
    }

    private Completable onFileCacheInvalidated(JsonObject data) {
        return performNOOPs();
    }

    private Completable performNOOPs() {
        return Observable.fromIterable(currentContextOptions.getHandlers())
                .map(this::performNOOPs)
                .flatMapCompletable(Completable::mergeArrayDelayError)
                .onErrorComplete();
    }

    private Completable[] performNOOPs(String name) {
        return appEntities.stream()
                .filter(entity -> Strings.CS.equals(entity.getName(), name))
                .map(entity -> coordinator.executeNOOP(entity, context))
                .toArray(Completable[]::new);
    }

    public static Builder builder() {
        return new Builder();
    }

    public static class Builder {
        private DnpContextJs context;
        private JsonObject config;
        private ApplicationCoordinator coordinator;
        private ApplicationEntitySet appEntities;
        private VerticleMessenger messenger;
        private TLAppScannerResults scannerResults;

        public Builder withContext(DnpContextJs context) {
            this.context = context;
            return this;
        }

        public Builder withConfig(JsonObject config) {
            this.config = config;
            return this;
        }

        public Builder withCoordinator(ApplicationCoordinator coordinator) {
            this.coordinator = coordinator;
            return this;
        }

        public Builder withAppEntities(ApplicationEntitySet appEntities) {
            this.appEntities = appEntities;
            return this;
        }

        public Builder withMessenger(VerticleMessenger messenger) {
            this.messenger = messenger;
            return this;
        }

        public Builder withScannerResults(TLAppScannerResults scannerResults) {
            this.scannerResults = scannerResults;
            return this;
        }

        /**
         * Create a new DebugController.
         *
         * @return New DebugController
         */
        public Try<DebugControllerImpl> build() {
            return Try.of(() -> {
                if (!ObjectUtils.allNotNull(context, coordinator, appEntities, messenger, scannerResults)) {
                    throw new IllegalArgumentException(
                            "context, coordinator, appEntities, messenger, scannerResults are all required");
                }

                return new DebugControllerImpl(this);
            });
        }
    }
}
