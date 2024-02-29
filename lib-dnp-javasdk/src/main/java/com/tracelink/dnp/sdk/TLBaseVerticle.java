package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.adminutils.VertxUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupManager;
import com.tracelink.dnp.routemanager.prefixlookup.PrefixLookupRegistry;
import com.tracelink.dnp.sdk.cache.ContextCacheRepo;
import com.tracelink.dnp.sdk.circuitbreaker.monitor.ResourceCircuitBreakerMonitor;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ModuleCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ResourceCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.config.KernelConfigMonitor;
import com.tracelink.dnp.sdk.config.ModuleConfigMonitor;
import com.tracelink.dnp.sdk.context.ApplicationContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.js.rx.JavaScriptClientSourceCache;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.context.synchronize.LeaderElectCollection;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.pubsub.VerticleTopic;
import com.tracelink.dnp.sdk.utils.ApplicationCollection;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.sdk.utils.TitleBanner;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.redisclient.utils.RedisEnvironment;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.reactivex.Completable;
import io.reactivex.Single;
import io.vertx.core.VertxOptions;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.AbstractVerticle;
import io.vertx.reactivex.core.Context;
import io.vertx.reactivex.core.Vertx;
import io.vertx.tracing.opentelemetry.OpenTelemetryOptions;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.Charset;
import java.nio.file.Paths;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

import static java.lang.String.format;

public abstract class TLBaseVerticle extends AbstractVerticle {


    public static final String LOCAL_CONFIG_NAME = "localConfig.json";

    protected String namespace;
    protected JsonObject config;
    protected boolean isLocal;
    protected boolean disableRouting;
    protected Context vertxContext;
    protected PropertiesUtils propertiesUtils = new PropertiesUtils();
    protected ContextLogger baseLogger;
    protected ApplicationContext applicationContext;
    protected ModuleContext moduleContext;
    private VerticleMessenger verticleMessenger;
    private PrefixLookupManager prefixLookupManager;
    private ModuleCircuitBreakerRegistry circuitBreakerRegistry;
    private MetricRegistry metricRegistry;

    protected abstract String getVerticleName();

    protected String getFQNVerticle() {
        return format("%s:%s", namespace, getVerticleName());
    }

    protected VerticleMessenger getMessenger() {
        return verticleMessenger;
    }

    protected ModuleCircuitBreakerRegistry getCircuitBreakerRegistry() {
        return circuitBreakerRegistry;
    }

    protected MetricRegistry getMetricRegistry() {
        return metricRegistry;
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
                .onErrorResumeNext(ex -> rxStop().onErrorComplete()
                        .andThen(Completable.error(ex)));
    }

    /**
     * Helper function to start the module
     *
     * @return Completable
     */
    private Completable startupRoutine() {
//        SdkTracerProvider sdkTracerProvider = SdkTracerProvider.builder().build();
//        OpenTelemetry openTelemetry = OpenTelemetrySdk.builder()
//                .setTracerProvider(sdkTracerProvider)
//                .setPropagators(ContextPropagators.create(W3CTraceContextPropagator.getInstance()))
//                .buildAndRegisterGlobal();
//
//        VertxOptions newVertxOptions = new VertxOptions()
//                .setTracingOptions(new OpenTelemetryOptions(openTelemetry));
//        Vertx newVertx = Vertx.vertx(newVertxOptions);

        // set vertx instance in VertxUtils for lib-admin-utils library
        VertxUtils.getInstance().init(vertx);

        // Save vertx variable in accessible places
        vertxContext = vertx.getOrCreateContext();
        config = vertxContext.config();

        // Load system variables for local dev
        isLocal = PropertiesUtils.isLocal();
        disableRouting = PropertiesUtils.disableRouting();

        // Load config when running locally
        loadLocalConfig();

        // Initialize resource circuit breaker monitor
        ResourceCircuitBreakerMonitor.getInstance().init();

        // Build module Context
        moduleContext = ModuleContext.builder(config)
                .withModuleClassLoader(this.getClass().getClassLoader())
                .withKernelConfiguration(KernelConfigMonitor.getCurrentConfig())
                .build();

        // Register items with the module collection
        verticleMessenger = new VerticleMessenger(vertx, moduleContext);
        metricRegistry = new MetricRegistry(moduleContext);
        circuitBreakerRegistry = new ModuleCircuitBreakerRegistry(moduleContext, metricRegistry, verticleMessenger);

        baseLogger.info("ADDING METRIC REGISTRY!!!!");
        ModuleCollection.addItems(moduleContext,
                verticleMessenger,
                metricRegistry,
                new ContextCacheRepo(),
                new JavaScriptClientSourceCache(),
                new LeaderElectCollection(),
                circuitBreakerRegistry);
        ResourceCircuitBreakerRegistry.getInstance().registerMessenger(verticleMessenger);

        applicationContext = ApplicationCollection.get(moduleContext);
        applicationContext.addModule(moduleContext, verticleMessenger);

        // Create logger
        String className;
        if (this instanceof TLApplicationVerticle) {
            className = "com.tracelink.startup." + getClass().getName();
        } else {
            className = getClass().getName();
        }
        baseLogger = Utils.createStartUpLogger(className, moduleContext);

        // Display Boot banner
        TitleBanner.logBanner(baseLogger, moduleContext.getModuleName(), moduleContext);
        TitleBanner.logConfig(baseLogger, config);

        if (isLocal && disableRouting) {
            var alertMsg = format("ROUTING DISABLED isLocal[%s] disableRouting[%s]", isLocal, disableRouting);
            TitleBanner.logAlert(baseLogger, alertMsg);
            return registerAndInitModule();
        } else {
            return createPrefixLookupManager()
                    .doOnSuccess(prefixLookupManager -> {
                        var alertMsg = format("ROUTING %s prefix[%s] isLocal[%s] disableRouting[%s]",
                                disableRouting ? "DISABLED" : "ENABLED",
                                moduleContext.getPrefix(),
                                isLocal,
                                disableRouting);
                        TitleBanner.logAlert(baseLogger, alertMsg);
                        this.prefixLookupManager = prefixLookupManager;
                    })
                    .doOnError(err -> baseLogger.error("Failed to create PrefixLookupManager", err))
                    .flatMapCompletable(ign -> registerAndInitModule());
        }

    }

    protected Completable onConfigChange(Map<String, Object> configMap) {
        return Completable.fromAction(() -> {
            TitleBanner.logConfigChange(baseLogger, moduleContext.getConfigMap(), configMap);

            moduleContext.setConfigMap(configMap);
            baseLogger = Utils.createStartUpLogger(this.getClass(), moduleContext);

            verticleMessenger.publish(VerticleTopic.APP_CONFIG_CHANGE,
                    com.tracelink.dnp.utils.parser.JsonObject.of(configMap));
        });
    }

    private Completable registerAndInitModule() {
        TitleBanner.logSection(baseLogger, "SETUP, INITIALIZE, REGISTER MODULE");

        com.tracelink.dnp.adminutils.EventUtils.createFromMethod = EventUtils::createFromMethod;

        baseLogger.info("Register config monitor load configs");
        ModuleConfigMonitor.register(moduleContext, this::onConfigChange);

        DnpContextRxImpl.registerFunctionsForLibAdminUtil(baseLogger);

        return this.initialize()
                .andThen(Completable.defer(this::registerConsumers))
                .andThen(Completable.fromAction(() -> baseLogger.info("Completed registering of consumers")))
                .andThen(Completable.defer(this::onStartup));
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
                .map(json -> new JsonObject(json))
                .map(localCfg -> localCfg.mergeIn(config))
                .map(localCfg -> config.mergeIn(localCfg))
                .map(JsonObject::toString)
                .flatMap(com.tracelink.dnp.utils.parser.JsonObject::fromJson);
    }

    @Override
    public Completable rxStop() {
        // NOTE: the use of defer here since we want to chain completables
        // but wait for the previous one to complete

        baseLogger.info("Shutting down verticle");
        return onStop()
                // unregister the consumers
                .andThen(Completable.defer(this::rxUnRegisterConsumers)
                        .doOnComplete(() -> baseLogger.info("Stopped app"))
                        .onErrorComplete())
                .andThen(Completable.fromAction(() ->
                        ResourceCircuitBreakerRegistry.getInstance().unregisterMessenger(verticleMessenger)))
                .andThen(Completable.fromAction(() -> ModuleCollection.removeAll(moduleContext)))
                .andThen(Completable.fromAction(() -> DefaultMetricRegistry.instance(moduleContext).removeAll()))
                .andThen(Completable.fromAction(() -> ModuleConfigMonitor.unregisterAll(moduleContext)))
                .andThen(Completable.fromAction(() -> applicationContext.removeModule(moduleContext)))
                // close instance cleanly
                .andThen(Completable.defer(this::shutdownInstance))
                .doOnComplete(() -> baseLogger.info("Unregistered member from Opus Cluster Manager"))
                // we need to close the vertx even if there is an error raised
                .doOnError(ex -> shutdownInstance())
                .onErrorComplete();
    }

    /**
     * Attempting graceful shutdown of member instance.
     */
    private Completable shutdownInstance() {
        baseLogger.info("shutdown of base verticle triggered");
        // When a module is deployed locally with sdk
        // When Deployed in the cluster  shutdown will get  triggered in vl-kernel
        if (isLocal && !propertiesUtils.disableShutdown()) {
            return vertx.rxClose()
                    .timeout(10, TimeUnit.SECONDS)
                    .andThen(Completable.fromAction(() -> {
                        baseLogger.info("Vertx instance has been closed");
                    }));
        }
        return Completable.complete();
    }

    protected Single<PrefixLookupManager> createPrefixLookupManager() {
        String redisAddr = RedisEnvironment.getRedisAddr();
        int redisPort = RedisEnvironment.getRedisPort();
        baseLogger.info("Redis Server address: {}, port: {}", redisAddr, redisPort);

        return PrefixLookupRegistry.getProvider().getManager(vertx, baseLogger, moduleContext.getConfigMap());
    }


    public PrefixLookupManager getPrefixLookupManager() {
        return prefixLookupManager;
    }

    /**
     * Initialize the verticle.
     *
     * @return Completable
     */
    public abstract Completable initialize();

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
