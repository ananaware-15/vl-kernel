package com.tracelink.dnp.sdk.polyglot;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.pool.GenericReferencedObjectPool;
import com.tracelink.dnp.sdk.pool.ObjectPoolOptions;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.pubsub.messages.ContextPoolCreatedMessage;
import com.tracelink.dnp.sdk.pubsub.messages.FileContentsChangeMessage;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.pool2.impl.GenericObjectPoolConfig;

import java.lang.annotation.Annotation;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

public class ApplicationCoordinatorImpl implements ApplicationCoordinator {

    private static final String NOOP_FUNCTION = "__noop";
    private final VerticleMessenger messenger;
    private final CachedFileSystem fileSystem;
    private final ContextLogger logger;
    private final MetricRegistry metricRegistry;
    private final String appConfigSubId;
    private final String debugConfigSubId;
    private final String fileChangeSubId;
    private final long periodicLoggingId;
    private final Map<Language, EntityRunner> runners = Maps.newHashMap();

    /**
     * Construct ApplicationCoordinator.
     *
     * @param builder - Application coordinator builder
     */
    ApplicationCoordinatorImpl(ApplicationCoordinatorBuilder builder) {
        this.messenger = builder.getMessenger();
        this.fileSystem = builder.getFileSystem();
        this.logger = builder.getLogger();
        this.metricRegistry = builder.getMetricRegistry();

        Arrays.stream(Language.values())
                .filter(Language::isExecutable)
                .forEach(lang -> runners.put(lang, new EntityRunner(lang, builder)));

        appConfigSubId = messenger.subscribe(VerticleTopic.APP_CONFIG_CHANGE, this::onConfigChange);
        debugConfigSubId = messenger.subscribe(VerticleTopic.REMOTE_DEBUG_CONFIG_CHANGE, this::onDebugConfigChange);
        fileChangeSubId = messenger.subscribe(VerticleTopic.FILE_CONTENTS_CHANGE, this::onFileContentsChange);

        ContextLogger poolMonitorLogger = Utils.createLogger(GlobalConstants.STARTUP_DATASPACE,
                "context-pool-monitor",
                GlobalConstants.LOGGER_OWNER_ID,
                getClass(),
                GlobalConstants.INITIAL_LP,
                builder.getModuleContext());
        poolMonitorLogger.info("Initializing ContextPool monitoring");
        Vertx vertx = VertxUtils.getInstance().getVertx().orElse(Vertx.vertx());
        periodicLoggingId = vertx.setPeriodic(60000,
                id -> runners.values().forEach(runner -> runner.logStats(poolMonitorLogger)));

        processConfigChange(JsonObject.of(builder.getModuleContext().getConfigMap()));
    }

    /**
     * Shut down the coordinator.
     */
    @Override
    public void close() {
        messenger.unsubscribe(appConfigSubId);
        messenger.unsubscribe(debugConfigSubId);
        messenger.unsubscribe(fileChangeSubId);
        VertxUtils.getInstance().getVertx().orElse(Vertx.vertx()).cancelTimer(periodicLoggingId);
        runners.values().forEach(EntityRunner::close);
    }

    /**
     * Execute the given entity and decode to class specified on the entity
     *
     * @param entity       - Entity to execute
     * @param dnpContext   - DNP context
     * @param timeoutMs    - Execution timeout
     * @param functionName - Name of function to execute
     * @param functionArgs - Function arguments
     * @return Execution result as the entity response type
     */
    @Override
    public <T> Single<T> executeEntity(ApplicationEntity<T> entity,
                                       DnpGuestContext dnpContext,
                                       long timeoutMs,
                                       String functionName,
                                       Object... functionArgs) {

        return executeEntityUndecoded(entity, dnpContext, timeoutMs, functionName, functionArgs)
                .map(entity::decodeResponse);
    }

    /**
     * Execute the given entity
     *
     * @param entity       - Entity to execute
     * @param dnpContext   - DNP context
     * @param timeoutMs    - Execution timeout
     * @param functionName - Name of function to execute
     * @param functionArgs - Function arguments
     * @return string of the execution result
     */
    @Override
    public <T> Single<String> executeEntityUndecoded(ApplicationEntity<T> entity,
                                                     DnpGuestContext dnpContext,
                                                     long timeoutMs,
                                                     String functionName,
                                                     Object... functionArgs) {

        Timer.Sample sample = Timer.start();
        PolyglotSource source = entity.buildSource(fileSystem);
        return Try.ofNullable(runners.get(entity.getLanguage()))
                .mapException(ex -> new BadRequestException("Cannot execute language [" + entity.getLanguage() + "]"))
                .toSingle()
                .flatMap(runner -> {
                    if (!isFunctionAvailable(functionName, source)) {
                        throw new UnsupportedOperationException("Unable to find JavaScript function: " + functionName);
                    }
                    return runner.execute(entity.getName(), dnpContext, source, timeoutMs, functionName, functionArgs);
                })
                .doOnEvent((ign, ex) -> {
                    Map<String, String> tags = Map.of(
                            "source", source.getName(),
                            "language", entity.getLanguage().name(),
                            "entityName", entity.getName(),
                            "functionName", functionName);
                    Timer timer = metricRegistry.timer("polyglot.coordinator.execute", tags);
                    sample.stop(timer);
                });
    }

    /**
     * Execute the NOOP function for the given entity.
     *
     * @param entity     - Entity to execute
     * @param dnpContext - DNP context
     * @return Completable (will always succeed)
     */
    @Override
    public Completable executeNOOP(ApplicationEntity<?> entity, DnpGuestContext dnpContext) {
        return executeEntity(entity, dnpContext, 0, NOOP_FUNCTION)
                .ignoreElement()
                .onErrorComplete();
    }

    /**
     * Evaluate the given source to verify whether it is valid code.
     *
     * @param source - Source to evaluate
     * @return Completable
     */
    @Override
    public Completable verifySource(PolyglotSource source) {
        return Try.ofNullable(runners.get(source.getLanguage()))
                .mapException(ex -> new BadRequestException("Cannot evaluate language [" + source.getLanguage() + "]"))
                .toSingle()
                .flatMapCompletable(runner -> runner.verifySource(source));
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
        logger.debug("ApplicationCoordinator notified of module config change: {}", data.toString());
        runners.values().forEach(runner -> runner.processConfigChange(data));
    }

    /**
     * Notification that the remote debugging config has changed.
     *
     * @param data - New configuration
     * @return Completable
     */
    private Completable onDebugConfigChange(JsonObject data) {
        return Completable.fromAction(() -> processDebugConfigChange(data));
    }

    private void processDebugConfigChange(JsonObject data) {
        logger.info("ApplicationCoordinator notified of debug config change: {}", data.toString());
        EngineDebugOptions debugOptions = EngineDebugOptions.fromConfig(data);
        runners.values().forEach(runner -> runner.processDebugConfigChange(debugOptions));
    }

    /**
     * Notification that file contents have changed.
     *
     * @param data - File contents changed message data
     * @return Completable
     */
    private Completable onFileContentsChange(JsonObject data) {
        return Completable.fromAction(() -> processFileContentsChange(data));
    }

    private void processFileContentsChange(JsonObject data) {
        FileContentsChangeMessage message = FileContentsChangeMessage.fromData(data);
        String filename = message.getFilename();
        logger.info("ApplicationCoordinator notified of change to file {}", filename);

        // Invalidate the cache for the file
        fileSystem.invalidateCacheFile(Path.of(filename));

        // Publish the message saying cache invalidated
        messenger.publish(VerticleTopic.FILE_CACHED_INVALIDATED, data);
    }

    private boolean isFunctionAvailable(String functionName, PolyglotSource source) {
        return NOOP_FUNCTION.equals(functionName) || source.getExports().contains(functionName);
    }

    static class EntityRunner {
        private final Language language;
        private final Vertx vertx;
        private final ModuleContext moduleContext;
        private final MetricRegistry metricRegistry;
        private final VerticleMessenger messenger;
        private final CachedFileSystem fileSystem;
        private final ContextLogger logger;
        private final List<Class<? extends Annotation>> allowAccess;
        private final PolyglotExecutor executor;
        private final String name;
        private final Map<String, PolyglotEngine> engines = Maps.newConcurrentMap();
        private ObjectPoolOptions poolOptions;
        private List<String> debugHandlers = Collections.emptyList();
        private GenericReferencedObjectPool<PolyglotContext> standardPool;
        private GenericReferencedObjectPool<PolyglotContext> debugPool;

        EntityRunner(Language language, ApplicationCoordinatorBuilder builder) {
            this.language = language;
            this.vertx = builder.getVertx();
            this.moduleContext = builder.getModuleContext();
            this.metricRegistry = builder.getMetricRegistry();
            this.messenger = builder.getMessenger();
            this.fileSystem = builder.getFileSystem();
            this.logger = builder.getLogger();
            this.allowAccess = builder.getAllowAccess();
            this.executor = PolyglotExecutor.builder()
                    .withLanguage(language)
                    .withMetricRegistry(builder.getMetricRegistry())
                    .build();
            this.name = String.join("_",
                    moduleContext.getModuleName(),
                    moduleContext.getBuildName(),
                    language.name().toLowerCase());
        }

        void close() {
            Optional.ofNullable(standardPool).ifPresent(GenericReferencedObjectPool::close);
            Optional.ofNullable(debugPool).ifPresent(GenericReferencedObjectPool::close);
        }

        Single<String> execute(String handlerName,
                               DnpGuestContext dnpContext,
                               PolyglotSource source,
                               long timeoutMs,
                               String functionName,
                               Object... functionArgs) {

            GenericReferencedObjectPool<PolyglotContext> pool = getPoolForHandler(handlerName);
            try {
                return executor.execute(pool, dnpContext, source, timeoutMs, false, functionName, functionArgs);
            } catch (Exception ex) {
                return Single.error(ex);
            }
        }

        Completable verifySource(PolyglotSource source) {
            GenericReferencedObjectPool<PolyglotContext> pool = getPoolForHandler(source.getName());
            return pool.borrowObject()
                    .flatMap(ref -> Try.success(ref)
                            .map(ReferencedObject::data)
                            .map(ctx -> ctx.parse(source))
                            .andFinally(ref::release))
                    .toCompletable();
        }

        void processConfigChange(JsonObject data) {
            PolyglotConfig polyglotConfig = PolyglotConfig.builder().withLanguage(language).build();
            ObjectPoolOptions options = polyglotConfig.getObjectPoolOptions(data);

            if (!options.equals(poolOptions)) {
                poolOptions = options;
                var pool = createStandardPool(options);
                pool.preparePool()
                        .onSuccess(() -> standardPool = pool)
                        .onSuccess(() -> logger.info("Successfully prepared pool [{}]", pool.name()))
                        .onFailure(ex -> logger.error("Failed to prepare pool [" + pool.name() + "]", ex));
            }
        }

        void processDebugConfigChange(EngineDebugOptions debugOptions) {
            if (debugOptions.isDebugEnabled()) {
                var pool = createDebugPool(poolOptions, debugOptions);
                pool.preparePool()
                        .onSuccess(() -> debugPool = pool)
                        .onSuccess(() -> debugHandlers = debugOptions.getHandlers())
                        .onSuccess(() -> logger.info("Successfully prepared pool [{}]", pool.name()))
                        .onFailure(ex -> logger.error("Failed to prepare pool [" + pool.name() + "]", ex));
            } else {
                debugPool = null;
                debugHandlers = Collections.emptyList();
                PolyglotEngine engine = engines.remove(debugPoolName(name));
                Optional.ofNullable(engine).ifPresent(PolyglotEngine::close);
            }
        }

        void logStats(ContextLogger logger) {
            Optional.ofNullable(standardPool).ifPresent(pool -> logStats(logger, pool));
            Optional.ofNullable(debugPool).ifPresent(pool -> logStats(logger, pool));
        }

        void logStats(ContextLogger logger, GenericReferencedObjectPool<PolyglotContext> pool) {
            logger.debug(() -> String.format("Context pool [%s]: %s",
                    pool.name(), Json.encode(pool.getStats()).getOrElseGet(ex -> "?? " + ex.toString())));
        }

        private GenericReferencedObjectPool<PolyglotContext> getPoolForHandler(String handlerName) {
            GenericReferencedObjectPool<PolyglotContext> pool;
            if (debugHandlers.contains(handlerName) && Objects.nonNull(debugPool)) {
                pool = debugPool;
            } else {
                pool = standardPool;
            }

            return pool;
        }

        @SuppressWarnings("rawtypes")
        private GenericReferencedObjectPool<PolyglotContext> createStandardPool(ObjectPoolOptions options) {

            GenericObjectPoolConfig poolConfig = new GenericObjectPoolConfig();
            poolConfig.setBlockWhenExhausted(true);
            poolConfig.setLifo(false);
            poolConfig.setFairness(true);
            poolConfig.setMinIdle(0);
            poolConfig.setMaxIdle(0);
            poolConfig.setMaxTotal(options.getMaxTotal());

            return createPool(standardPoolName(name), ContextPoolType.STANDARD, poolConfig, EngineDebugOptions.empty());
        }

        @SuppressWarnings("rawtypes")
        private GenericReferencedObjectPool<PolyglotContext> createDebugPool(ObjectPoolOptions options,
                                                                             EngineDebugOptions debugOptions) {

            GenericObjectPoolConfig poolConfig = new GenericObjectPoolConfig();
            poolConfig.setBlockWhenExhausted(true);
            poolConfig.setLifo(false);
            poolConfig.setFairness(true);
            poolConfig.setMinIdle(0);
            poolConfig.setMaxIdle(0);
            poolConfig.setMaxTotal(options.getMaxTotal() / 4);

            return createPool(debugPoolName(name), ContextPoolType.DEBUG, poolConfig, debugOptions);
        }

        @SuppressWarnings({"rawtypes", "resource"})
        private GenericReferencedObjectPool<PolyglotContext> createPool(String name,
                                                                        ContextPoolType type,
                                                                        GenericObjectPoolConfig poolConfig,
                                                                        EngineDebugOptions debugOptions) {
            PolyglotEngine polyglotEngine = engines.compute(name, (key, existing) -> {
                if (Objects.nonNull(existing)) {
                    existing.close();
                }

                logger.info("Creating engine for context pool [{}] {}", name, debugOptions.toMap());
                return PolyglotEngine.builder()
                        .withAllowAccess(allowAccess)
                        .withDebugOptions(debugOptions)
                        .withLanguage(language)
                        .withLogger(logger)
                        .withFileSystem(fileSystem)
                        .withMetricRegistry(metricRegistry)
                        .withVertx(vertx)
                        .build();
            });

            var pool = GenericReferencedObjectPool.<PolyglotContext>builder()
                    .withName(name)
                    .withType(PolyglotContext.class)
                    .withLogger(logger)
                    .withModuleContext(moduleContext)
                    .withObjectSupplier(polyglotEngine::newContext)
                    .withPoolConfig(poolConfig)
                    .build();

            ContextPoolCreatedMessage message =
                    new ContextPoolCreatedMessage(name, type, poolConfig, debugOptions.toMap());
            messenger.publish(VerticleTopic.CONTEXT_POOL_CREATED, message);

            return pool;
        }

        private static String standardPoolName(String name) {
            return name + "_standard";
        }

        private static String debugPoolName(String name) {
            return name + "_debug";
        }
    }
}
