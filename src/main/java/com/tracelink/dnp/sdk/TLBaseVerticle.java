package com.tracelink.dnp.sdk;

import com.fasterxml.jackson.databind.JsonNode;
import com.google.common.collect.Lists;
import com.tracelink.dnp.adminutils.MessageClient;
import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.api.context.PrefixLookupManager;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.datameshpipelinemanager.datameshfactv1.DatameshPipelineManagerDataMeshFactV1;
import com.tracelink.dnp.sdk.config.ModuleConfigMonitor;
import com.tracelink.dnp.sdk.context.ApplicationContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.transport.rx.MessageClientRxImpl;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupManagerVertex;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupRegistry;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.Schedulers;
import com.tracelink.dnp.sdk.utils.TLThreadHelper;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.redisclient.utils.RedisEnvironment;
import com.tracelink.wv.utils.factgen.DeltaCalculator;
import com.tracelink.wv.utils.factgen.FactGenerator;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.AbstractVerticle;
import io.vertx.reactivex.core.Context;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.Charset;
import java.nio.file.Paths;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;


public abstract class TLBaseVerticle extends AbstractVerticle {

    public static final String LOCAL_CONFIG_NAME = "localConfig.json";

    // A thread pool to handle non-reactive message handlers
    protected ExecutorService messageHandlersThreadPool;
    private int threadPoolSize;
    private int msgThreadPoolSize;
    protected String namespace;
    protected JsonObject config;
    protected boolean isLocal;
    protected boolean disableRouting;
    protected Context vertxContext;
    protected PropertiesUtils propertiesUtils = new PropertiesUtils();
    protected ContextLogger baseLogger;
    protected ModuleContext moduleContext;

    protected abstract String getVerticleName();

    protected String getFQNVerticle() {
        return String.format("%s:%s", namespace, getVerticleName());
    }

    /**
     * Entry point for Verticle
     *
     * @return Completable
     */
    @Override
    public Completable rxStart() {

        return startupRoutine()
                .doOnComplete(() -> baseLogger.info("Completed start up routine"))
                .doOnError(ex -> baseLogger.error("Failed to start module ! ", ex))
                // if there is an error starting the app, call rxStop
                .onErrorResumeNext(ex -> rxStop())
                .onErrorComplete();
    }

    /**
     * Helper function to start the module
     *
     * @return Completable
     */
    private Completable startupRoutine() {
        //set vertx instance in VertxUtils for lib-admin-utils library
        VertxUtils.getInstance().init(vertx);

        // Create PrefixLookupManager and AWS client
        // To disable routing if people set both isLocal and disableRouting as true
        isLocal = propertiesUtils.isLocal();
        disableRouting = propertiesUtils.disableRouting();
        vertxContext = vertx.getOrCreateContext();
        config = vertxContext.config();
        loadLocalConfig();

        ModuleContext moduleContextFromConfig = ModuleContext.fromConfig(config);
        moduleContext = ModuleContext.builder(moduleContextFromConfig)
                .withModuleClassLoader(this.getClass().getClassLoader())
                .build();
        if (config.size() > 0) {
            ApplicationContext.init(moduleContext);
        }

        setupThreadPool();

        baseLogger = Utils.createStartUpLogger(this.getClass(), moduleContext);
        baseLogger.info("Starting module: " + moduleContext.getModuleName());
        baseLogger.info("Loaded config: {}", config.toString());
        baseLogger.info(String.format("Library SDK Version: %s",
                TLBaseVerticle.class.getPackage().getImplementationVersion()));

        if (threadPoolSize > 0) {
            baseLogger.info("Initialized thread pool with size {}", threadPoolSize);
        }
        if (msgThreadPoolSize > 0) {
            baseLogger.info("Initialized messaging thread pool with size {}", msgThreadPoolSize);
        }

        ModuleConfigMonitor.register(moduleContext, this::onConfigChange);

        MessageClient.publishDataMeshFactUnsafe = (header,
                                                   onBehalfOfApplication,
                                                   businessObjectName,
                                                   businessObjectVersion,
                                                   action,
                                                   reasonForChange,
                                                   messageType,
                                                   originalPayload,
                                                   updatedPayload) -> {
            var logger = Utils.createLogger(
                    header.getDataspace(),
                    header.getEventName(),
                    header.getContext().getOwnerId(),
                    this.getClass().getName(),
                    header.getLicensePlate(),
                    moduleContext
            );
            JsonNode deltaCalculator = DeltaCalculator.calculateDelta(
                    Json.IMPL.getMapper().readTree(originalPayload),
                    Json.IMPL.getMapper().readTree(updatedPayload)
            );
            FactGenerator factGenerator = FactGenerator.builder(logger)
                    .withOnBehalfOfApplication(onBehalfOfApplication)
                    .withObjectSchemaName(businessObjectName)
                    .withObjectSchemaVersion(businessObjectVersion)
                    .withAction(FactGenerator.Action.valueOf(action))
                    .withModifiedData(deltaCalculator.toString())
                    .withUpdatedData(updatedPayload)
                    .withReasonForChange(reasonForChange)
                    .build();
            DatameshPipelineManagerDataMeshFactV1 dataMeshFactMessage = factGenerator.generateDataMeshFactMessage();
            var dataMeshFactPayload = Json.encode(dataMeshFactMessage).get();
            var client = new MessageClientRxImpl(logger, header, moduleContext, vertx, null);
            return client.publishFactBaseUnsafe(messageType, dataMeshFactPayload);
        };

        com.tracelink.dnp.adminutils.MessageClient.publishFactUnsafe = (header, messageType, payload) -> {
            var logger = Utils.createLogger(
                    header.getDataspace(),
                    header.getEventName(),
                    header.getContext().getOwnerId(),
                    this.getClass().getName(),
                    header.getLicensePlate(),
                    moduleContext
            );
            var client = new MessageClientRxImpl(logger, header, moduleContext, vertx, null);
            return client.publishFactBaseUnsafe(messageType, payload);
        };

        com.tracelink.dnp.adminutils.MessageClient.timerPublishFact = (messageClient, messageType, payload, authzToken,
                                                                       licensePlate, localizationCode) ->
            ((MessageClientRxImpl) messageClient).timerPublishFact(messageType, payload,
                    authzToken, licensePlate, localizationCode);

        com.tracelink.dnp.adminutils.EventUtils.createFromMethod = EventUtils::createFromMethod;

        if (isLocal && disableRouting) {
            return postBuildLookupMgrStage();
        } else {
            return registerPrefixLookupManager()
                    .flatMapCompletable(lookupManager -> postBuildLookupMgrStage());
        }
    }

    protected Completable onConfigChange(Map<String, Object> configMap) {
        return Completable.fromAction(() -> {
            baseLogger.info("onConfigChange : new  : {}", Json.encode(configMap).orElse(""));
            baseLogger.info("onConfigChange : prev : {}", Json.encode(moduleContext.getConfigMap()).orElse(""));

            moduleContext = ModuleContext.builder(moduleContext).withConfigMap(configMap).build();
            baseLogger = Utils.createStartUpLogger(this.getClass(), moduleContext);
        });
    }

    private synchronized void setupThreadPool() {
        threadPoolSize = EnvironmentUtils.getThreadPoolSize();
        Schedulers.put(vertx, moduleContext, threadPoolSize);
        setupMessageThreadPoolIfNecessary();
    }

    private synchronized void setupMessageThreadPoolIfNecessary() {
        // Get configuration for message handlers threads pool
        msgThreadPoolSize = Integer.parseInt(getStringFromConfigMap("msgThreadPoolSize", "0"));
        // Use a separate thread pool if configured, otherwise use the default thread pool
        if (msgThreadPoolSize > 0) {
            messageHandlersThreadPool = Executors.newFixedThreadPool(msgThreadPoolSize);
        } else {
            // Use the event handler thread pool by default
            messageHandlersThreadPool = TLThreadHelper.getThreadPoolExecutorService();
        }
    }

    /**
     * Extract a String value from the Config Map nested in the Vert.x Config object.
     */
    private String getStringFromConfigMap(String key, String def) {
        JsonObject configMap = config.getJsonObject("moduleConfigMap");
        return configMap == null ? def : configMap.getString(key, def);
    }

    private Completable postBuildLookupMgrStage() {
        // NOTE: the use of defer here, since we want to chain completables
        // but wait for the previous one to complete
        return this.registerConsumers()
                .andThen(Completable.fromAction(() -> baseLogger.info("Completed registering of consumers")))
                .andThen(Completable.defer(this::onStartup));

        // TODO Setup Healthservice

        // TODO load configs

        // TODO Setup Metrics

        // TODO Register Healthchecks

        // TODO Register Local Instance

        // TODO Setup AWS connections

        // TODO Check Route Map

        // TODO Register Consumers
    }

    private void loadLocalConfig() {
        if (isLocal) {
            AtomicReference<String> confFileArg = new AtomicReference<>();
            if (CollectionUtils.isNotEmpty(this.processArgs())) {
                confFileArg.set(Lists.partition(this.processArgs(), 2).stream()
                        .filter(part -> part.size() == 2
                                && part.get(0).equals("-conf")
                                && StringUtils.isNotEmpty(part.get(1)))
                        .map(part -> part.get(1))
                        .findFirst()
                        .orElse(null));
            }

            Try.of(() -> {
                if (StringUtils.isNotEmpty(confFileArg.get())) {
                    System.out.printf("[%s] Loading config file %s\n",
                            Thread.currentThread().getName(), confFileArg.get());
                    return IOUtils.toString(Paths.get(confFileArg.get()).toUri(), Charset.defaultCharset());
                } else {
                    confFileArg.set(LOCAL_CONFIG_NAME);
                    System.out.printf("[%s] Loading default config file %s\n",
                            Thread.currentThread().getName(), confFileArg.get());
                    return ResourceUtils.loadResource(LOCAL_CONFIG_NAME);
                }
            }).filter(StringUtils::isNotEmpty)
                    .flatMap(this::parseLocalConfig)
                    .mapException(ex -> ex instanceof NoSuchElementException
                                        ? new IllegalArgumentException("File missing or empty")
                                        : ex)
                    .onFailure(ex -> {
                        String msg = "Failed to load config file '" + confFileArg.get() + "'";
                        if (baseLogger != null) {
                            baseLogger.error(msg, ex);
                        } else {
                            System.err.println("ERROR: " + msg);
                            ex.printStackTrace(System.err);
                        }
                    });
        }
    }

    private Try<com.tracelink.dnp.utils.parser.JsonObject> parseLocalConfig(String cfgStr) {
        return Try.success(cfgStr)
                .flatMap(cfg -> Json.decodeValue(cfg, Map.class))
                .map((Function<Map, com.tracelink.dnp.utils.parser.JsonObject>)
                        com.tracelink.dnp.utils.parser.JsonObject::new)
                .onSuccess(configJson ->
                        configJson.getMap().forEach((key, value) -> config.put(key, value)));
    }

    @Override
    public Completable rxStop() {
        // NOTE: the use of defer here since we want to chain completables
        // but wait for the previous one to complete
        //TODO LOOK INTO ->
        /*
                public void removeAllForNode(String nodeId) {
            List<IgniteRegistrationInfo> toRemove = map.query(new ScanQuery<IgniteRegistrationInfo, Boolean>((k, v) ->
             k.registrationInfo().nodeId().equals(nodeId)))
              .getAll().stream()
              .map(Cache.Entry::getKey)
              .collect(Collectors.toList());
            for (IgniteRegistrationInfo info : toRemove) {
              try {
                map.remove(info);
              } catch (IllegalStateException | CacheException t) {
                //ignore
              }
            }
          }
         */
        baseLogger.info("Shutting down verticle");
        return onStop()
                // unregister the consumers
                .andThen(Completable.defer(this::rxUnRegisterConsumers)
                        .doOnComplete(() -> baseLogger.info("Stopped app")))
                // close hazelcast instance cleanly
                .andThen(Completable.defer(this::shutdownInstance)
                        .timeout(10, TimeUnit.SECONDS))
                .doOnComplete(() -> baseLogger.info("Unregistered member from Ignite Cluster Manager"))
                // we need to close the vertx even if there is an error raised
                .doOnError(ex -> shutdownInstance())
                .onErrorComplete();
    }

    /**
     * Attempting graceful shutdown for member instance from hazelcast network
     * Since HazelcastClusterManager is not created manually by the sdk or kernel
     * vertx.close() will internally closeClusterManager
     * https://github.com/eclipse-vertx/vert.x/blob/71c6cff74ab1bd7eb4641a1f6eb87ca90e199fe6/src/main/java/
     * io/vertx/core/impl/VertxImpl.java#L499
     * https://github.com/vert-x3/vertx-hazelcast/issues/38
     */
    private Completable shutdownInstance() {
        baseLogger.info("shutdown of base verticle triggered");
        // When a module is deployed locally with sdk
        // When Deployed in the cluster  shutdown will get  triggered in vl-kernel
        if (isLocal && !propertiesUtils.disableShutdown()) {
            return vertx.rxClose()
                    .andThen(Completable.fromAction(() -> {
                        baseLogger.info("Vertx instance has been closed");
                        TLThreadHelper.terminate();
                    }));
        }
        return Completable.complete();
    }

    protected synchronized Single<PrefixLookupManager> registerPrefixLookupManager() {

        if (PrefixLookupRegistry.getPrefixLookupManager() != null) {
            return Single.just(PrefixLookupRegistry.getPrefixLookupManager());
        }

        String redisAddr = RedisEnvironment.getRedisAddr();
        int redisPort = RedisEnvironment.getRedisPort();
        baseLogger.info("Redis Server address: {}, port: {}", redisAddr, redisPort);

        return createPrefixLookupManager(redisAddr, redisPort)
                .doOnSuccess(PrefixLookupRegistry::setPrefixLookupManager);
    }

    private Single<PrefixLookupManager> createPrefixLookupManager(String redisAddr, int redisPort) {
        return Single.fromCallable(() -> new PrefixLookupManagerVertex.PrefixLookupManagerVertexBuilder(
                redisAddr, redisPort, vertx, baseLogger)
                .build())
                .flatMap(PrefixLookupManagerVertex::initializeRedisClient);
    }

    /**
     * This method is implemented by all Application Verticles
     * Includes the logic to start the app
     *
     * @return Completable
     */
    protected abstract Completable onStartup();

    /**
     * This method is implemented by all Application Verticles
     * Includes the logic to shutdown the app
     *
     * @return Completable
     */
    protected abstract Completable onStop();

    /**
     * This method is implemented by all Application Verticles
     * Includes the logic to unregister services
     *
     * @return Completable
     */
    public abstract Completable rxUnRegisterConsumers();

    /**
     * Method to register consumers
     *
     * @return Completable of the consumer registration progress
     */
    public abstract Completable registerConsumers();

}
