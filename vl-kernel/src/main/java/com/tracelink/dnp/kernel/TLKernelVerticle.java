package com.tracelink.dnp.kernel;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import com.tracelink.dnp.adminutils.k8probe.startup.StartupProbeSettings;
import com.tracelink.dnp.adminutils.k8probe.startup.StartupProbeSettingsClient;
import com.tracelink.dnp.adminutils.mpf.MessageClientRegistry;
import com.tracelink.dnp.adminutils.sdk.EnvironmentUtils;
import com.tracelink.dnp.adminutils.sdk.PropertiesUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.kernel.awskafkalistcluster.TLKafkaListClusterSetRedis;
import com.tracelink.dnp.kernel.configs.DeployConfigUtil;
import com.tracelink.dnp.kernel.deploy.ArtifactDownloader;
import com.tracelink.dnp.kernel.deploy.DeploymentData;
import com.tracelink.dnp.kernel.deploy.VerticleDeployer;
import com.tracelink.dnp.kernel.utils.ModuleContextUtils;
import com.tracelink.dnp.pojos.environmentmanager.runtimedeploymentdefinitionv2.Data;
import com.tracelink.dnp.pojos.environmentmanager.runtimedeploymentdefinitionv2.EnvironmentManagerRuntimeDeploymentDefinitionV2;
import com.tracelink.dnp.pojos.environmentmanager.runtimedeploymentdefinitionv2.RuntimeApplicationDefinitionTypeDefinition;
import com.tracelink.dnp.pojos.environmentmanager.runtimedeploymentdefinitionv2.RuntimeModuleInformationTypeDefinition;
import com.tracelink.dnp.pojos.environmentmanager.runtimedeploymentdefinitionv2.RuntimeModuleManifestTypeDefinition;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.kernel.ApplicationConfig;
import com.tracelink.dnp.pojos.kernel.AppsConfig;
import com.tracelink.dnp.pojos.kernel.DeploymentConfig;
import com.tracelink.dnp.sdk.TLApplicationVerticle;
import com.tracelink.dnp.sdk.TLBaseVerticle;
import com.tracelink.dnp.sdk.TLLauncher;
import com.tracelink.dnp.sdk.circuitbreaker.TLCircuitBreaker;
import com.tracelink.dnp.sdk.circuitbreaker.monitor.ResourceCircuitBreakerMonitor;
import com.tracelink.dnp.sdk.circuitbreaker.registry.ResourceCircuitBreakerRegistry;
import com.tracelink.dnp.sdk.config.ModuleConfigMonitor;
import com.tracelink.dnp.sdk.config.TLConfigRetriever;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.rx.WVCacheManager;
import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import com.tracelink.dnp.sdk.health.liveness.LivenessStatus;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.metrics.ContainerMetricRegistry;
import com.tracelink.dnp.sdk.models.moduledef.ApplicationStartupPriority;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.kafka.TLKafkaConsumer;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.JsonSchemaManager;
import com.tracelink.dnp.sdk.utils.TitleBanner;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import com.tracelink.dnp.utils.parser.Yaml;
import com.tracelink.wvcache.WVCacheCompartment;
import com.tracelink.wvcache.WVCacheCompartmentImpl;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.reactivex.Observable;
import io.reactivex.Scheduler;
import io.reactivex.Single;
import io.reactivex.internal.functions.Functions;
import io.reactivex.schedulers.Schedulers;
import io.vertx.config.ConfigChange;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.http.HttpServer;
import io.vertx.reactivex.ext.healthchecks.HealthCheckHandler;
import io.vertx.reactivex.ext.healthchecks.HealthChecks;
import io.vertx.reactivex.ext.web.RequestBody;
import io.vertx.reactivex.ext.web.Route;
import io.vertx.reactivex.ext.web.Router;
import io.vertx.reactivex.ext.web.RoutingContext;
import io.vertx.reactivex.ext.web.handler.BodyHandler;
import io.vertx.reactivex.micrometer.PrometheusScrapingHandler;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.MutablePair;
import org.apache.commons.lang3.tuple.Pair;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;

import java.io.File;
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.BlockingDeque;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.Semaphore;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.worldview.rx.WVCacheManager.getCompartmentPrefix;
import static com.tracelink.dnp.sdk.utils.GlobalConstants.PROMETHEUS_OWNER_ID;
import static com.tracelink.dnp.utils.DnpUtils.utcNow;
import static software.amazon.awssdk.core.client.config.SdkAdvancedAsyncClientOption.FUTURE_COMPLETION_EXECUTOR;

@SuppressWarnings("UnstableApiUsage")
public class TLKernelVerticle extends TLBaseVerticle {

    private static final int MAX_PARALLEL_DEPLOYS = Runtime.getRuntime().availableProcessors() * 2;
    private static final boolean DISABLE_KUBERNETES_PROBES =
            EnvironmentUtils.getValue("DISABLE_KUBERNETES_PROBES", false);
    private static final String METRICS_PREFIX = "kernel.";
    private static final String METRICS_RUNNING_MODULES = METRICS_PREFIX + "running_modules";
    private static final String METRICS_RUNNING_MANIFESTS = METRICS_PREFIX + "running_manifests";
    private static final String METRICS_RUNNING_APPS = METRICS_PREFIX + "running_applications";
    private static final String METRICS_DEPLOY_PREFIX = METRICS_PREFIX + "deploy.";
    private static final String METRICS_DEPLOY_MODULE_FORMAT =
            METRICS_DEPLOY_PREFIX + "%s.%s.%s"; // appName.moduleName.[success|failure]
    private static final String METRICS_DEPLOY_APP_FORMAT =
            METRICS_DEPLOY_PREFIX + "%s.%s";    // appName.[success|failure]
    private static String bucket_name = "";
    private final Map<ModuleContext, DeploymentIdAndIsoGroup> mapModuleToDeployIdAndIsoGroup = Maps.newConcurrentMap();
    private static DeploymentConfig deploymentConfig;
    private static ContextLogger kernelLogger;
    private final ConfigChange configChangeItem = new ConfigChange();
    private final TLLoaderManager loaderManager = new TLLoaderManager();
    private final Semaphore configChangeSemaphore = new Semaphore(1);
    private final BlockingDeque<ConfigChange> configChangeQueue = new LinkedBlockingDeque<>();
    private final Map<Integer, TLApplicationVerticle> moduleKeyToVerticle = Maps.newConcurrentMap();
    private final AtomicBoolean isShutdown = new AtomicBoolean();
    private final AtomicInteger totalDeployedVerticles = new AtomicInteger(0);
    private final ThreadPoolExecutor deployExecutor;
    private final Scheduler deployScheduler;
    private final AtomicReference<String> runtimeStartupCompleteMsg = new AtomicReference<>(StringUtils.EMPTY);
    private final AtomicBoolean isStarted = new AtomicBoolean(false);
    private final ArtifactDownloaderFactory artifactDownloaderFactory;
    private final VerticleDeployerFactory verticleDeployerFactory;
    private Router router;

    @FunctionalInterface
    interface ArtifactDownloaderFactory {
        ArtifactDownloader create(String artifactBucket, ContextLogger logger, ModuleContext moduleContext);
    }

    @FunctionalInterface
    interface VerticleDeployerFactory {
        VerticleDeployer create(Vertx vertx,
                                DeploymentConfig deploymentConfig,
                                ContextLogger baseLogger,
                                TLLoaderManager loaderManager,
                                DeploymentData deploymentData);
    }

    /**
     * Construct TLKernelVerticle.
     */
    @SuppressWarnings("unused")
    public TLKernelVerticle() {
        this(ArtifactDownloader::new, VerticleDeployer::new);
    }

    TLKernelVerticle(ArtifactDownloaderFactory downloaderFactory, VerticleDeployerFactory deployerFactory) {
        ThreadFactory factory = new ThreadFactoryBuilder().setNameFormat("kernel-deploy-%d").build();
        deployExecutor = new ThreadPoolExecutor(0, MAX_PARALLEL_DEPLOYS,
                1L, TimeUnit.MINUTES,
                new LinkedBlockingQueue<>(), factory);
        deployScheduler = Schedulers.from(deployExecutor);
        artifactDownloaderFactory = downloaderFactory;
        verticleDeployerFactory = deployerFactory;
    }

    protected String getVerticleName() {
        return getClass().getSimpleName();
    }

    @Override
    public Completable rxUnRegisterConsumers() {
        return Completable.complete();
    }

    @SuppressWarnings("ResultOfMethodCallIgnored")
    @Override
    protected Completable onStartup() {
        isStarted.set(false);

        if (kernelLogger == null) {
            kernelLogger = Utils.createLogger(GlobalConstants.STARTUP_DATASPACE, "kernelLogger",
                    "prometheus", TLKernelVerticle.class, baseLogger.getLicensePlate(), moduleContext);
        }
        DeployConfigUtil.setLogger(kernelLogger);
        LivenessManager.getInstance().setLogger(kernelLogger);

        setupConfigChange();

        MessageRegistries.init();

        // Retrieve and process configuration
        TLConfigRetriever tlConfigRetriever = new TLConfigRetriever(vertx, kernelLogger, this::onConfigChange);
        tlConfigRetriever.initialize().flatMap(TLConfigRetriever::rxGetConfig)
                .doOnSuccess(x -> TitleBanner.logSection(kernelLogger, "BEGIN MODULE DEPLOYMENT"))
                .doOnSuccess(x -> logRuntimeInfo())
                .doOnSuccess(x -> kernelLogger.info("Config retrieved: {}", x.encodePrettily()))
                .doOnError(e -> {
                    kernelLogger.error("Failed to retrieve config", e);
                    LivenessManager.getInstance().setAliveStatusFalse("Failed to retrieve config");
                })
                .flatMap(this::setUpKafkaListCluster)
                .flatMap(this::processConfig)
                .doOnSuccess(x -> kernelLogger.info("Done processing config, {} modules deployed", x.size()))
                .doOnError(ex -> {
                    kernelLogger.error("Failed to process config", ex);
                    LivenessManager.getInstance().setAliveStatusFalse("Failed to process config");
                })
                .filter(ign -> Objects.nonNull(deploymentConfig))
                .flatMapCompletable(this::publishStartupMessage)
                .subscribeOn(Schedulers.io())
                .subscribe(this::onStartupComplete, this::onStartupError);

        router = Router.router(vertx);
        router.route().handler(BodyHandler.create());

        // TODO Needs to be revisited, this is a simple health check to start
        HealthCheckHandler healthCheckHandler = HealthCheckHandler.createWithHealthChecks(HealthChecks.create(vertx));
        router.get("/health").handler(healthCheckHandler);

        router.get("/metrics").blockingHandler(PrometheusScrapingHandler.create());

        router.get("/applications").handler(this::getApplications);

        router.get("/reload").handler(this::sendReload);

        router.get("/start").handler(DISABLE_KUBERNETES_PROBES ? this::probeDisabled : this::getStart);
        router.get("/ready").handler(DISABLE_KUBERNETES_PROBES ? this::probeDisabled : this::getReady);
        router.get("/alive").handler(DISABLE_KUBERNETES_PROBES ? this::probeDisabled : this::getAlive);

        router.get("/reset-cache").handler(this::resetWVcache);

        router.post("/reload-cache").handler(this::reloadWVcache);

        router.get("/get-cache-prefix").handler(this::getWvCachePrefix);

        router.get("/schemas").handler(this::getSchemas);

        router.get("/shutdown").handler(this::performShutdown);

        router.post("/trigger-runtime-startup-complete").handler(this::triggerRuntimeStartupComplete);

        HttpServer server = vertx.createHttpServer();
        server.requestHandler(router)
                .rxListen(Integer.parseInt(System.getProperty("port", "9000")))
                .doOnSuccess(svr ->
                        kernelLogger.info("Kernel HTTP server started on port {}, paths: {}",
                                svr.actualPort(),
                                router.getRoutes().stream().map(Route::getPath).collect(Collectors.toList())))
                .doOnError(ex -> kernelLogger.error("Failed to start HTTP server", ex))
                .subscribe();

        return Completable.complete();
    }

    private void logRuntimeInfo() {
        Runtime runtime = Runtime.getRuntime();
        kernelLogger.info("Runtime info: availableProcessors:{}, freeMemory:{}, maxMemory:{}, totalMemory:{}",
                runtime.availableProcessors(), runtime.freeMemory(), runtime.maxMemory(), runtime.totalMemory());
    }

    private Single<JsonObject> setUpKafkaListCluster(JsonObject config) {
        var setUpKafkaListCluster = EnvironmentUtils.getValue("ENABLE_KAFKA_LIST_CLUSTER", false);
        if (setUpKafkaListCluster) {
            new TLKafkaListClusterSetRedis()
                    .startKafkaListClusterPoller(vertx, kernelLogger);
        }
        return Single.just(config);
    }

    private void onStartupComplete() {
        TitleBanner.logSection(kernelLogger, "DONE MODULE DEPLOYMENT");
        isStarted.set(true);
    }

    private void onStartupError(Throwable ex) {
        TitleBanner.logAlert(kernelLogger, "MODULE DEPLOYMENT FAILED");
        kernelLogger.error("Error during module deployment", ex);
    }

    @Override
    protected Completable onStop() {
        kernelLogger.info("shutdown of base verticle triggered");
        isStarted.set(false);

        // When Deployed in the cluster shutdown will get triggered in vl-kernel
        List<String> applicationIds = deploymentConfig.getAppsConfig()
                .getApps()
                .stream()
                .filter(Objects::nonNull)
                .map(ApplicationConfig::getApplicationId)
                .filter(StringUtils::isNotEmpty)
                .collect(Collectors.toList());

        if (applicationIds.isEmpty()) {
            return vertx.rxClose()
                    .doOnComplete(() -> kernelLogger.info("Vertx instance has been closed"));
        } else {
            return Completable.complete();
        }
    }

    private void getStart(RoutingContext routingContext) {
        Single<StartupProbeSettings> startupProbeSettingsChain;
        if (deploymentConfig.getTldbConfig() != null) {
            // Ask Redis whether we should enable the startup probe
            StartupProbeSettingsClient client = new StartupProbeSettingsClient();
            startupProbeSettingsChain = client.getSettings(kernelLogger, deploymentConfig.getDeploymentTag());
        } else {
            // Startup probe is enabled
            startupProbeSettingsChain = Single.just(new StartupProbeSettings().withEnable(true));
        }

        //noinspection ResultOfMethodCallIgnored
        startupProbeSettingsChain
                .observeOn(Schedulers.io())
                .map(settings -> {
                    kernelLogger.debug("Probe settings from Redis for [{}]: {}",
                            deploymentConfig.getDeploymentTag(), settings);
                    // If enabled wait for startup to complete, otherwise simply return 200 OK
                    return settings.isEnable()
                            ? isStarted.get() ? 200 : 503
                            : 200;
                })
                .onErrorResumeNext(ex -> {
                    kernelLogger.error("Failed to get startup probe settings for "
                            + deploymentConfig.getDeploymentTag(), ex);
                    return Single.just(500);
                })
                .subscribe(code -> routingContext.response().setStatusCode(code).end(StringUtils.EMPTY));
    }

    private void getReady(RoutingContext routingContext) {
        Single<StartupProbeSettings> startupProbeSettingsChain;
        if (deploymentConfig.getTldbConfig() != null) {
            // Ask Redis whether we should enable the startup probe
            StartupProbeSettingsClient client = new StartupProbeSettingsClient();
            startupProbeSettingsChain = client.getSettings(kernelLogger, deploymentConfig.getDeploymentTag());
        } else {
            // Startup probe is enabled
            startupProbeSettingsChain = Single.just(new StartupProbeSettings().withEnable(true));
        }

        //noinspection ResultOfMethodCallIgnored
        startupProbeSettingsChain
                .observeOn(Schedulers.io())
                .map(settings -> {
                    kernelLogger.debug("Probe settings from Redis for [{}]: {}",
                            deploymentConfig.getDeploymentTag(), settings);
                    // If enabled wait for startup to complete, otherwise simply return 200 OK
                    return settings.isEnable()
                            ? isStarted.get() && ResourceCircuitBreakerMonitor.getInstance().isHealthy() ? 200 : 503
                            : 200;
                })
                .onErrorResumeNext(ex -> {
                    kernelLogger.error("Failed to get startup probe settings for "
                            + deploymentConfig.getDeploymentTag(), ex);
                    return Single.just(500);
                })
                .subscribe(code -> routingContext.response().setStatusCode(code).end(StringUtils.EMPTY));
    }

    private void getAlive(RoutingContext routingContext) {
        LivenessStatus livenessStatus = LivenessManager.getInstance().getLivenessStatus();
        int livenessStatusCode = livenessStatus.getIsAlive() ? 200 : 503;

        JsonObject livenessStatusJson = new JsonObject();
        if (!livenessStatus.getIsAlive()) {
            livenessStatusJson.put("reasonCode", livenessStatus.getReasonCode());
        }

        routingContext.response().setStatusCode(livenessStatusCode).end(livenessStatusJson.toString());
    }

    private void probeDisabled(RoutingContext routingContext) {
        routingContext.response().setStatusCode(200).end("Disabled via environment variable");
    }

    @SuppressWarnings("ResultOfMethodCallIgnored")
    private void performShutdown(RoutingContext routingContext) {
        StringBuilder alert = new StringBuilder("Received shutdown request, stopping all modules.");
        Optional.ofNullable(routingContext.body())
                .map(RequestBody::asJsonObject)
                .map(JsonObject::toString)
                .ifPresent(body -> alert.append("  Request: ").append(body));

        TitleBanner.logAlert(kernelLogger, alert.toString());
        isShutdown.set(true);
        TLLauncher.setShutdownInProgress();

        /*
         Shutdown sequence:
         - Stop all Message Pipeline Managers.  This needs to be done before opening the circuit breakers.
         - Force open the Kafka Consumer circuit breaker.  This will deregister all handlers and cause the readiness
           probe to start failing.
         - Delay a few seconds to allow handlers to unregister and any work that is in-progress to complete.
           - Delay can be increased if/when TLDB and OPA become true sidecar containers.  Currently, they shut down
             at the same time as the kernel so any delays to wait for work to complete might be futile.
         - Stop all modules.
         - Stop Vertx.
         - Exit the kernel.
         */
        MPFMessagePipelineManagerRegistry.getInstance().shutdown()
                .onErrorComplete()
                .andThen(Single.defer(() -> Single.fromCallable(ResourceCircuitBreakerRegistry::getInstance)))
                .map(registry -> registry.getCircuitBreaker(TLKafkaConsumer.class))
                .doOnSuccess(TLCircuitBreaker::transitionToForcedOpenState)
                .delay(5000, TimeUnit.MILLISECONDS)
                .doOnSuccess(ign -> TitleBanner.logAlert(kernelLogger, "Proceeding to stop all modules"))
                .flatMap(ign -> createUndeployWork(mapModuleToDeployIdAndIsoGroup.keySet()))
                .ignoreElement()
                .onErrorComplete()
                .andThen(Completable.defer(() -> rxStop()
                        .onErrorComplete()))
                .andThen(Completable.defer(() -> routingContext.response().setStatusCode(204).rxEnd()
                        .onErrorComplete()))
                .andThen(Completable.defer(() -> vertx.rxClose().timeout(5, TimeUnit.SECONDS)
                        .onErrorComplete()))
                .subscribeOn(Schedulers.io())
                .subscribe(() -> {
                    TitleBanner.logAlert(kernelLogger, "Shutdown complete");
                    System.exit(0);
                });
    }

    private void triggerRuntimeStartupComplete(RoutingContext routingContext) {
        String msg = runtimeStartupCompleteMsg.get();
        if (StringUtils.isNotEmpty(msg)) {
            String status = "Successfully published runtime startup complete message";
            sendRuntimeDeploymentMessageAsync(msg)
                    .andThen(Completable.defer(() -> routingContext.response()
                            .setStatusMessage(status)
                            .setStatusCode(200)
                            .rxEnd(status)))
                    .subscribeOn(Schedulers.io())
                    .subscribe();
        } else {
            String status = "Startup never completed, unable to publish runtime startup complete message";
            routingContext.response()
                    .setStatusMessage(status)
                    .setStatusCode(500)
                    .rxEnd(status)
                    .subscribeOn(Schedulers.io())
                    .subscribe();
        }
    }

    private void getApplications(RoutingContext routingContext) {
        Set<String> apps = mapModuleToDeployIdAndIsoGroup.keySet().stream()
                .map(ModuleContext::getApplicationName)
                .collect(Collectors.toSet());
        routingContext.response().end(String.join(", ", apps));
    }

    private void sendReload(RoutingContext routingContext) {
        //  /reload?name=?
        final String name = routingContext.request().getParam("name");
        if (name == null) {
            routingContext.response().end("a name is required");
        } else {
            JsonObject jo = new JsonObject();
            jo.put("jarlist", name);
            configChangeItem.setPreviousConfiguration(configChangeItem.getNewConfiguration());
            configChangeItem.setNewConfiguration(jo);
            onConfigChange(configChangeItem);
            routingContext.response().end("reload processed for " + name);
        }
    }

    @SuppressWarnings("ResultOfMethodCallIgnored")
    private void resetWVcache(RoutingContext routingContext) {
        // /reset-cache?appname=?&envname=?&dataspace=?
        final String appName = routingContext.request().getParam("appname");
        final String env = routingContext.request().getParam("envname");
        final String dataspace = routingContext.request().getParam("dataspace");

        if (appName == null) {
            routingContext.response().end("an appname is required");
        } else if (env == null) {
            routingContext.response().end("an envname is required");
        } else if (dataspace == null) {
            routingContext.response().end("a dataspace is required");
        } else {
            WVCacheCompartment compartment = new WVCacheCompartmentImpl(appName, env, dataspace,
                    WVCacheCompartment.WVDataStoreType.MEMCACHED);
            Single<Long> numNotified = Observable.fromIterable(moduleKeyToVerticle.values())
                    .flatMapIterable(vcl -> vcl.getMemcachedClientDelegateMap().values())
                    .toList()
                    .flatMap(delegates -> WVCacheManager.resetCompartmentPrefix(kernelLogger, compartment, delegates));

            numNotified.subscribe(c -> {
                        kernelLogger.info("flagged {} memcacheDelegates for compartment reset", c);
                        String msg = String.format("reset processed for %s \n%d memcache clients notified\n",
                                compartment, c);
                        routingContext.response().end(msg);
                    },
                    t -> {
                        kernelLogger.error("error during reset", t);
                        routingContext.response().end("ERROR during reset " + t + "\n");
                    }
            );
        }
    }

    private void reloadWVcache(RoutingContext routingContext) {
        // /reload-cache?appname=?&envname=?&dataspace=?
        final String appName = routingContext.request().getParam("appname");
        final String env = routingContext.request().getParam("envname");
        final String dataspace = routingContext.request().getParam("dataspace");
        String licensePlate = routingContext.request().getParam("licensePlate"); //optional param

        if (licensePlate == null) {
            licensePlate = "reload-cache-" + appName;
        }
        ContextLogger logger = DnpLoggerFactory.builder()
                .withLicensePlate(licensePlate).createLogger(TLKernelVerticle.class);

        if (StringUtils.isAnyEmpty(appName, env, dataspace)) {
            routingContext.response().setStatusCode(400)
                    .putHeader("Content-Type", "application/json; charset=utf-8")
                    .end("appname/envname/dataspace/ is required, please check all params");
        } else {
            WVCacheCompartment compartment = new WVCacheCompartmentImpl(appName, env, dataspace,
                    WVCacheCompartment.WVDataStoreType.MEMCACHED);
            Observable.fromIterable(moduleKeyToVerticle.values())
                    .flatMapIterable(vcl -> vcl.getMemcachedClientDelegateMap().values())
                    .toList()
                    .flatMap(delegates -> WVCacheManager.getCompartmentPrefix(logger, compartment, delegates, true))
                    .doOnSuccess(cpts -> {
                        logger.info("flagged {} memcacheDelegates for compartment reload,"
                                + "new prefixes are :{}", cpts.size(), cpts);
                        String response = StringUtils.join(cpts.stream().distinct().iterator(), ";");
                        if (StringUtils.isEmpty(response)) {
                            routingContext.response().end("No compartments to reload");
                        } else {
                            routingContext.response().end(response);
                        }
                    })
                    .doOnError(throwable -> {
                        logger.error("error during reload", throwable);
                        routingContext.response().setStatusCode(500)
                                .putHeader("Content-Type", "application/json; charset=utf-8")
                                .end("error during reload" + throwable.getMessage());
                    }).subscribe();
        }
    }

    private void getWvCachePrefix(RoutingContext routingContext) {
        // /get-cache-prefix?appname=?&envname=?&dataspace=?
        final String appName = routingContext.request().getParam("appname");
        final String env = routingContext.request().getParam("envname");
        final String dataspace = routingContext.request().getParam("dataspace");
        String licensePlate = routingContext.request().getParam("licensePlate"); //optional param

        if (licensePlate == null) {
            licensePlate = "get-cache-prefix" + appName;
        }
        ContextLogger logger = DnpLoggerFactory.builder()
                .withLicensePlate(licensePlate).createLogger(TLKernelVerticle.class);

        if (StringUtils.isAnyEmpty(appName, env, dataspace)) {
            routingContext.response().setStatusCode(400)
                    .putHeader("Content-Type", "application/json; charset=utf-8")
                    .end("appname/envname/dataspace/ is required, please check all params");
        } else {
            WVCacheCompartment compartment = new WVCacheCompartmentImpl(appName, env, dataspace,
                    WVCacheCompartment.WVDataStoreType.MEMCACHED);

            Observable.fromIterable(moduleKeyToVerticle.values())
                    .flatMapIterable(vcl -> vcl.getMemcachedClientDelegateMap().values())
                    .toList()
                    .flatMap(delegates -> getCompartmentPrefix(logger, compartment, delegates, false))
                    .doOnSuccess(cpts -> {
                        logger.info("getCachePrefix for {} memcacheDelegates for compartment", cpts.size());
                        String response = StringUtils.join(cpts.stream().distinct().iterator(), ";");
                        if (StringUtils.isEmpty(response)) {
                            routingContext.response().end("No compartments found!");
                        } else {
                            routingContext.response().end(response);
                        }
                    })
                    .doOnError(throwable -> {
                        logger.error("error during getCachePrefix", throwable);
                        routingContext.response().setStatusCode(500)
                                .putHeader("Content-Type", "application/json; charset=utf-8")
                                .end("error during getCachePrefix" + throwable.getMessage());
                    }).subscribe();
        }
    }

    private void getSchemas(RoutingContext routingContext) {
        // /get-schemas[?appname=appName[&topic=topicName]]
        String appName = routingContext.request().getParam("appname");
        String topic = routingContext.request().getParam("topic");
        if (StringUtils.isEmpty(appName)) {
            // Return list of applications
            var apps = SchemasRepo.getInstance(kernelLogger).getListOfApps();
            Json.encode(apps).toSingle()
                    .doOnSuccess(resp -> routingContext.response().end(resp))
                    .doOnError(ex -> {
                        kernelLogger.error("Error getting list of apps", ex);
                        routingContext.response().setStatusCode(500)
                               .end("Error getting list of apps, error: " + ex.getMessage());
                    })
                    .subscribe();
        } else {
            // Return schemas for a specific application
            if (StringUtils.isEmpty(topic)) {
                // Return list of schemas for a specific application
                SchemasRepo.getInstance(kernelLogger).getSchemasForApp(appName)
                        .map(Map::keySet)
                        .flatMap(keys -> Json.encode(keys).toMaybe())
                        .doOnSuccess(resp -> routingContext.response().end(resp))
                        .doOnError(ex -> {
                            kernelLogger.error("Error getting schemas for app: " + appName, ex);
                            routingContext.response().setStatusCode(500)
                                    .end("Error getting schemas for app: " + appName + ", error: " + ex.getMessage());
                        })
                        .subscribe();
            } else {
                // Return schemas for a specific application and topic
                String eventName = String.format("%s/%s.json", JsonSchemaManager.EVENTS_KEY, topic);
                String typeName = String.format("%s/%s.json", JsonSchemaManager.TYPES_KEY, topic);
                String relationshipName = String.format("%s/%s.json", JsonSchemaManager.RELATIONSHIPS_KEY, topic);
                SchemasRepo.getInstance(kernelLogger).getSchemasForApp(appName).map(map -> {
                    String type;
                    String schema;
                    if (map.containsKey(eventName)) {
                        type = JsonSchemaManager.EVENTS_KEY;
                        schema = map.get(eventName);
                    } else if (map.containsKey(typeName)) {
                        type = JsonSchemaManager.TYPES_KEY;
                        schema = map.get(typeName);
                    } else if (map.containsKey(relationshipName)) {
                        type = JsonSchemaManager.RELATIONSHIPS_KEY;
                        schema = map.get(relationshipName);
                    } else {
                        String errMsg = String.format("Failed to find schema for topic %s and application %s",
                                topic, appName);
                        throw new NotFoundException(errMsg);
                    }
                    return Pair.of(type, schema);
                }).doOnSuccess(pair -> {
                    String resp = String.join(System.lineSeparator(), pair.getLeft().toUpperCase(), pair.getRight());
                    routingContext.response().end(resp);
                }).doOnError(ex -> {
                    kernelLogger.error("Error getting schemas for app: " + appName + ", topic: " + topic, ex);
                    int statusCode;
                    String resp;
                    if (ex instanceof NotFoundException) {
                        statusCode = 400;
                        resp = ex.getMessage();
                    } else {
                        statusCode = 500;
                        resp = "Error getting schemas for app: " + appName + ", topic: " + topic
                                + ", error: " + ex.getMessage();
                    }

                    routingContext.response().setStatusCode(statusCode).end(resp);
                }).subscribe();
            }
        }
    }

    @Override
    public Completable registerConsumers() {
        return Completable.complete();
    }

    @Override
    public Completable initialize() {
        if (kernelLogger == null) {
            kernelLogger = Utils.createLogger(GlobalConstants.STARTUP_DATASPACE, "kernelLogger",
                    "prometheus", TLKernelVerticle.class, baseLogger.getLicensePlate(), moduleContext);

        }
        return Completable.complete();
    }

    @SuppressWarnings("ResultOfMethodCallIgnored")
    void setupConfigChange() {
        ExecutorService configChangeExecutor = Executors.newSingleThreadExecutor();
        configChangeExecutor.submit(() -> {
            while (!this.isShutdown.get()) {
                try {
                    ConfigChange configChange = configChangeQueue.pollFirst(10, TimeUnit.SECONDS);
                    if (configChange != null) {
                        kernelLogger.info("onConfigChange : accepted configuration change {}",
                                configChange.getNewConfiguration().toString());
                        configChangeSemaphore.acquire();
                        handleConfigChange(configChange)
                                .timeout(10, TimeUnit.MINUTES)
                                .doFinally(configChangeSemaphore::release)
                                .subscribeOn(Schedulers.io())
                                .subscribe(
                                        () -> kernelLogger.info("onConfigChange : complete"),
                                        ex -> {
                                            kernelLogger.warn("onConfigChange : error applying changes", ex);
                                            if (configChangeQueue.isEmpty()) {
                                                // Resubmit to the queue
                                                onConfigChange(configChange);
                                            }
                                        });
                    }
                } catch (InterruptedException ex) {
                    // Ignore
                }
            }
        });
    }

    void onConfigChange(ConfigChange configChange) {
        if (!configChange.getNewConfiguration().isEmpty() && !this.isShutdown.get()) {
            try {
                configChangeQueue.put(configChange);
            } catch (InterruptedException ex) {
                kernelLogger.warn("onConfigChange : Failed to queue config change " + configChange.toJson(), ex);
            }
        } else {
            kernelLogger.info("onConfigChange : Ignoring configuration notification: isEmpty? {}, isShutdown? {}",
                    configChange.getNewConfiguration().isEmpty(), this.isShutdown.get());
        }
    }

    Completable handleConfigChange(ConfigChange configChange) {
        configChangeItem.setPreviousConfiguration(configChange.getPreviousConfiguration());
        configChangeItem.setNewConfiguration(configChange.getNewConfiguration());
        kernelLogger.info("onConfigChange : new  : {}", configChange.getNewConfiguration().toString());
        kernelLogger.info("onConfigChange : prev : {}", configChange.getPreviousConfiguration().toString());

        getKernelConfig(configChange.getNewConfiguration());

        List<ModuleContext> configurationModuleContexts = Optional.of(configChange)
                .map(ConfigChange::getNewConfiguration)
                .map(this::notifyAndSetNewConfigChange)
                .map(this::getModuleContextList)
                .orElse(Lists.newArrayList());

        Set<ModuleContext> currentlyDeployedModules = mapModuleToDeployIdAndIsoGroup.keySet();
        Collection<ModuleContext> modulesToDeploy
                = CollectionUtils.subtract(configurationModuleContexts, currentlyDeployedModules);
        Collection<ModuleContext> modulesToUndeploy
                = CollectionUtils.subtract(currentlyDeployedModules, configurationModuleContexts);
        Set<String> affectedApps = modulesToDeploy.stream()
                .map(ModuleContext::getApplicationName)
                .collect(Collectors.toSet());
        kernelLogger.info("currentlyDeployedModule: {}", currentlyDeployedModules);
        kernelLogger.info("Artifacts in new config: {}", configurationModuleContexts);
        kernelLogger.info("Artifacts to undeploy: {}", modulesToUndeploy);
        kernelLogger.info("Artifacts to deploy: {}", modulesToDeploy);
        kernelLogger.info("Affected applications: {}", affectedApps);

        var undeployWork = createUndeployWork(modulesToUndeploy)
                .doOnSuccess(list -> kernelLogger.info("Undeployed all verticles from the list: size: {}",
                        list.size()))
                .doOnError(err -> {
                    // Note: if verticle fails to undeploy, setting liveness would allow kubernetes to restart the pod
                    // as the kernel has reached an unknown state. This prevents the kernel from continuing to run
                    // while it is not able to deploy verticles.
                    kernelLogger.error("Error while undeploying verticles", err);
                    LivenessManager.getInstance().setAliveStatusFalse("Undeploy failed");
                });

        var deployWork = deployModules(modulesToDeploy, this::appDeployComplete)
                .doOnSuccess(deps -> kernelLogger.info("Deployed all verticles from the list: size: {}",
                        deps.size()))
                .doOnError(err -> kernelLogger.error("Error while deploying verticles:", err))
                .flatMap(deps -> deps.isEmpty()
                        ? Single.just(deps)
                        : publishStartupMessage(deps).toSingleDefault(deps));

        var configNotifyWork = Flowable.fromIterable(configurationModuleContexts)
                .parallel()
                .runOn(Schedulers.io())
                .flatMap(ctx -> ModuleConfigMonitor.notify(
                        ctx, ModuleContextUtils.getModuleConfigMap(ctx), kernelLogger).toFlowable())
                .sequential()
                .ignoreElements();

        return triggerDeploymentStarted(affectedApps)
                .andThen(Completable.fromAction(() ->
                        MessageRegistries.get().getLeft().updateModuleContexts(configurationModuleContexts)))
                .andThen(undeployWork)
                .flatMap(x -> deployWork)
                .flatMap(x -> configNotifyWork.toSingle(() -> x))
                .doOnSuccess(ids -> kernelLogger.info("onConfigChange : finished applying config changes"))
                .ignoreElement();
    }

    private Single<List<ModuleContext>> createUndeployWork(Collection<ModuleContext> modulesToUndeploy) {
        return Observable.fromIterable(modulesToUndeploy)
                .map(ctx -> Pair.of(ctx, mapModuleToDeployIdAndIsoGroup.get(ctx)))
                .flatMapSingle(pair -> undeployVerticle(pair.getRight().getDeploymentId()).toSingle(pair::getLeft))
                .doOnNext(ctx -> {
                    var depId = mapModuleToDeployIdAndIsoGroup.get(ctx).getDeploymentId();
                    loaderManager.removeByDeploymentId(depId);
                    mapModuleToDeployIdAndIsoGroup.remove(ctx);
                })
                .toList();
    }

    private Single<List<DeploymentData>> processConfig(JsonObject config) {
        return Single.just(config)
                .doOnSuccess(configChangeItem::setNewConfiguration)
                .doOnSuccess(this::getKernelConfig)
                .doOnSuccess(this::notifyAndSetNewConfigChange)
                .doOnSuccess(cfg -> {
                    var metricsRegistry = ContainerMetricRegistry.getInstance();
                    Map<String, String> tags = Map.of(
                            "deploymentName", deploymentConfig.getDeploymentName(),
                            "deploymentTag", deploymentConfig.getDeploymentTag());
                    metricsRegistry.gauge(METRICS_RUNNING_MODULES,
                            totalDeployedVerticles,
                            AtomicInteger::doubleValue,
                            tags);
                    metricsRegistry.gauge(METRICS_RUNNING_MANIFESTS,
                            mapModuleToDeployIdAndIsoGroup,
                            map -> map.keySet().stream().map(ModuleContext::getManifestId).distinct().count(),
                            tags);
                    metricsRegistry.gauge(METRICS_RUNNING_APPS,
                            mapModuleToDeployIdAndIsoGroup,
                            map -> map.keySet().stream().map(ModuleContext::getApplicationId).distinct().count(),
                            tags);
                })
                .map(this::getModuleContextList)
                .map(modules -> {
                    if (modules.isEmpty()) {
                        kernelLogger.error("Kernel running with No manifests to deploy. "
                                + "Please remove deployment from environment using TDE.");
                    }
                    return modules;
                })
                .flatMap(modules -> deployModules(modules, this::appDeployComplete));
    }

    /**
     * Trigger Pipeline Registry that deployment has started for given apps.
     *
     * @param affectedApps Apps which need to be paused for deployment
     * @return Completable
     */
    private Completable triggerDeploymentStarted(Set<String> affectedApps) {
        if (affectedApps.isEmpty()) {
            kernelLogger.debug(() -> "No affected apps to trigger for deployment started");
            return Completable.complete();
        }
        kernelLogger.debug(() -> "Triggering deployment started for the following apps: "
                + StringUtils.join(affectedApps, ","));
        MPFMessagePipelineManagerRegistry pipelineManagerRegistry = MessageRegistries.get().getLeft();
        return pipelineManagerRegistry.deploymentStarted(affectedApps)
                .doOnComplete(() -> kernelLogger.debug(() -> "Triggered pause for MPF deployment start"))
                .doOnError(ex -> kernelLogger.error("Failed to trigger pause for MPF deployment start", ex));
    }

    /**
     * Trigger Pipeline Registry that deployment has finished for given app.
     *
     * @param appName Application which has finished deployment
     * @return Completable
     */
    private Completable triggerDeploymentFinished(String appName) {
        kernelLogger.debug("Triggering deployment finished for the following app: {}", appName);
        MPFMessagePipelineManagerRegistry pipelineManagerRegistry = MessageRegistries.get().getLeft();
        return pipelineManagerRegistry.deploymentFinished(appName)
                .doOnComplete(() -> kernelLogger.debug(() -> "Triggered resume after MPF deployment finished"))
                .doOnError(ex -> kernelLogger.error("Failed to trigger resume after MPF deployment finished", ex));
    }

    /**
     * Trigger Pipeline Registry that deployment has finished for given app, in error.
     *
     * @param appName Application which has finished deployment
     * @param err Deployment error
     * @return Completable
     */
    private Completable triggerDeploymentFinishedWithError(String appName, Throwable err) {
        kernelLogger.warn("Triggering deployment finished with error for the following app: " + appName, err);
        MPFMessagePipelineManagerRegistry pipelineManagerRegistry = MessageRegistries.get().getLeft();
        return pipelineManagerRegistry.handleDeploymentFinishedInError(appName, err)
                .doOnComplete(() -> kernelLogger.warn(() -> "Triggered stop after MPF deployment encountered an error"))
                .doOnError(ex -> kernelLogger.error("Failed to trigger stop after MPF deployment encountered "
                        + "an error", ex));
    }

    private void getKernelConfig(JsonObject obj) {
        bucket_name = Try.ofNullable(obj)
                .map(config -> config.getString("jarS3BucketName"))
                .getOrElseGet(e -> {
                    kernelLogger.error("fail to get config for jarS3BucketName", e);
                    return "";
                });
    }

    private List<ModuleContext> getModuleContextList(JsonObject config) {
        List<ModuleContext> moduleContextList = Optional.ofNullable(config)
                .map(DeployConfigUtil::parseConfig)
                .filter(DeployConfigUtil::deploymentConfigCheckNull)
                .map(depConfig -> Optional.ofNullable(depConfig.getAppsConfig())
                        .map(AppsConfig::getApps).orElse(new ArrayList<>())
                        .stream()
                        .filter(DeployConfigUtil::isAppConfigValid)
                        .map(applicationConfig -> DeployConfigUtil.createModuleContexts(applicationConfig,
                                depConfig.getDeploymentName()))
                        .flatMap(Collection::stream)
                        .collect(Collectors.toList()))
                .orElse(new ArrayList<>());

        if (moduleContextList.isEmpty()) {
            kernelLogger.warn("empty list for module to deploy, something wrong?");
        }
        return moduleContextList;
    }

    private JsonObject notifyAndSetNewConfigChange(JsonObject config) {
        Optional.ofNullable(config)
                .map(DeployConfigUtil::parseConfig)
                .filter(DeployConfigUtil::deploymentConfigCheckNull)
                .map(DeployConfigUtil::processKernelConfig)
                .map(deployConfig -> {
                    deploymentConfig = deployConfig;
                    return deploymentConfig;
                });

        return config;
    }

    private void storeDeploymentId(Pair<DeploymentData, String> deploymentAndIsoGroup,
                                   ContextLogger logger) {

        DeploymentData deploymentData = deploymentAndIsoGroup.getLeft();
        DeploymentIdAndIsoGroup deploymentIdAndIsoGroup =
                new DeploymentIdAndIsoGroup(deploymentData.getDeploymentId(), deploymentAndIsoGroup.getRight());

        logger.info(String.format("Deployment ID [%s], Iso Group [%s]",
                deploymentIdAndIsoGroup.getDeploymentId(), deploymentIdAndIsoGroup.getIsoGroup()));
        mapModuleToDeployIdAndIsoGroup.put(deploymentData.getModuleContext(), deploymentIdAndIsoGroup);
    }

    Single<List<DeploymentData>> deployModules(Collection<ModuleContext> modules,
                                               BiConsumer<String, Throwable> appDeployCallback) {
        // Set core size to MAX_PARALLEL_DEPLOYS otherwise RX will only use 1 thread
        deployExecutor.setCorePoolSize(MAX_PARALLEL_DEPLOYS);

        // Create S3 client
        ThreadFactory factory = new ThreadFactoryBuilder().setNameFormat("kernel-download-%d").build();
        ExecutorService downloadExecutor = Executors.newFixedThreadPool(16, factory);
        final S3AsyncClient s3Client = S3AsyncClient.builder()
                .credentialsProvider(DefaultCredentialsProvider.builder().build())
                .region(Region.US_EAST_1)
                .asyncConfiguration(builder -> builder.advancedOption(FUTURE_COMPLETION_EXECUTOR, downloadExecutor))
                .build();

        ExecutorService extractExecutor = Executors.newSingleThreadExecutor();
        Scheduler extractScheduler = Schedulers.from(extractExecutor);

        Map<ApplicationStartupPriority, List<ModuleContext>> modulesMap = modules.stream()
                .collect(Collectors.groupingBy(ModuleContext::getApplicationStartupPriority));

        // Loop through each priority level in priority order and deploy the modules for each
        Single<List<DeploymentData>> results = Single.just(Lists.newArrayList());
        for (ApplicationStartupPriority priority : ApplicationStartupPriority.values()) {
            List<ModuleContext> moduleList = modulesMap.get(priority);
            if (CollectionUtils.isNotEmpty(moduleList)) {
                results = results
                        .doOnSuccess(ign -> kernelLogger.debug("Deploying modules for priority {}", priority))
                        .flatMap(allDeploys -> deployModules(moduleList, appDeployCallback, s3Client, extractScheduler)
                                .doOnSuccess(allDeploys::addAll)
                                .map(dd -> allDeploys));
            }
        }

        return results
                .doOnEvent((ign, ex) -> {
                    // Close S3 client
                    Try.run(s3Client::close);

                    // Shutdown the download and extract executors
                    Try.run(extractScheduler::shutdown);
                    Try.run(extractExecutor::shutdown);
                    Try.run(downloadExecutor::shutdown);

                    // Set core size to 0 to clean up all deployment threads
                    deployExecutor.setCorePoolSize(0);
                });
    }

    private Single<List<DeploymentData>> deployModules(
            Collection<ModuleContext> modules,
            BiConsumer<String, Throwable> appDeployDoneCallback,
            S3AsyncClient s3Client,
            Scheduler extractScheduler) {

        // Download artifacts
        long deployStartTime = System.currentTimeMillis();
        Single<Map<String, Path>> artifactDownloads = Flowable.fromIterable(modules)
                .distinct(ModuleContext::getArtifactName)
                .map(mod -> artifactDownloaderFactory.create(bucket_name, kernelLogger, mod))
                .flatMap(downloader -> downloader.downloadArtifactFromBucket(s3Client)
                        .map(path -> Pair.of(downloader.getArtifactName(), path))
                        .toFlowable())
                .collect(Functions.justCallable(Maps.newHashMap()),
                        (map, item) -> map.put(item.getLeft(), item.getRight()));

        Single<List<DeploymentData>> deploymentDatas = artifactDownloads.map(map -> modules.stream()
                .map(ctx -> {
                    Path outputFilePath = map.get(ctx.getArtifactName());
                    return new DeploymentData()
                            .withModuleContext(ctx)
                            .withArtifactName(outputFilePath.getFileName().toString())
                            .withArtifactLocation(outputFilePath.toString())
                            .withArtifact(outputFilePath.toFile());
                }).collect(Collectors.toList()));

        // Extract artifacts, one at a time
        Single<List<VerticleDeployer>> deployers = deploymentDatas
                .flattenAsFlowable(list -> list)
                .observeOn(extractScheduler)
                .flatMap(dd -> {
                    var vd = verticleDeployerFactory.create(vertx, deploymentConfig, kernelLogger, loaderManager, dd);
                    return vd.expandArtifactAndCreateVerticleTemplate()
                            .toFlowable();
                })
                .toList();

        // Group modules by application name to know when all modules of an application have been deployed
        Map<String, MutablePair<AtomicInteger, Throwable>> modulesToBeDeployed = Maps.newHashMap();
        modules.forEach(ctx -> {
            var counterPair = modulesToBeDeployed.computeIfAbsent(ctx.getApplicationName(),
                    ign -> MutablePair.of(new AtomicInteger(0), null));
            counterPair.getLeft().incrementAndGet();
        });

        Map<String, String> tags = Map.of(
                "deploymentName", deploymentConfig.getDeploymentName(),
                "deploymentTag", deploymentConfig.getDeploymentTag());

        // Deploy modules
        return deployers.flattenAsFlowable(list -> list)
                .parallel(MAX_PARALLEL_DEPLOYS)
                .runOn(deployScheduler)
                .flatMap(vd -> {
                    Timer.Sample deployTimerSample = Timer.start();
                    return vd.deploy()
                            .observeOn(deployScheduler)
                            .doOnSuccess(res -> {
                                storeDeploymentId(res, vd.getLogger());
                                // Save the verticle so we can notify it for reset-cache calls
                                DeploymentData deploymentData = res.getLeft();
                                moduleKeyToVerticle.put(
                                        deploymentData.getModuleContext().moduleHash(),
                                        deploymentData.getDeployedVerticle());
                                totalDeployedVerticles.incrementAndGet();
                            })
                            .doOnEvent((res, ex) -> {
                                ModuleContext ctx = vd.getModuleContext();
                                String appName = ctx.getApplicationName();
                                String moduleName = ctx.getModuleName();
                                String msg = String.format("Deploy module %s:%s:%s:%s : ",
                                        appName, ctx.getManifestId(), moduleName, ctx.getBuildName());
                                if (ex != null) {
                                    kernelLogger.error(msg + "FAIL", ex);
                                } else {
                                    kernelLogger.info(msg + "SUCCESS");
                                }

                                String metricName = String.format(METRICS_DEPLOY_MODULE_FORMAT,
                                        appName, moduleName, (ex == null ? "success" : "failure"));
                                var metricRegistry = ContainerMetricRegistry.getInstance();
                                var timer = metricRegistry.timer(metricName, tags);
                                deployTimerSample.stop(timer);

                                var appPair = modulesToBeDeployed.get(appName);
                                if (ex != null) {
                                    appPair.setRight(ex);
                                }

                                int modulesRemain = appPair.getLeft().decrementAndGet();
                                if (modulesRemain == 0) {
                                    long diff = System.currentTimeMillis() - deployStartTime;
                                    String appMetricName = String.format(METRICS_DEPLOY_APP_FORMAT,
                                            appName, (appPair.getRight() == null ? "success" : "failure"));
                                    metricRegistry.timer(appMetricName, tags).record(diff, TimeUnit.MILLISECONDS);
                                    appDeployDoneCallback.accept(appName, appPair.getRight());
                                }
                            })
                            .onErrorResumeNext(ex -> Single.just(Pair.of(null, null)))
                            .filter(pair -> pair.getLeft() != null)
                            .map(Pair::getLeft)
                            .toFlowable();
                })
                .sequential()
                .toList();
    }

    private void appDeployComplete(String appName, Throwable ex) {
        String msg = String.format("Deploy application %s: %s", appName, ex == null ? "SUCCESS" : "FAIL");
        TitleBanner.logAlert(kernelLogger, msg);
        Completable chain = (ex == null)
                ? triggerDeploymentFinished(appName)
                : triggerDeploymentFinishedWithError(appName, ex);
        chain.subscribeOn(Schedulers.io()).subscribe();
    }

    private Completable undeployVerticle(String deploymentID) {
        return vertx.rxUndeploy(deploymentID)
                .doOnComplete(() -> {
                    kernelLogger.info("Undeployed deployment ID [{}]", deploymentID);
                    totalDeployedVerticles.decrementAndGet();
                });
    }

    private Completable publishStartupMessage(List<DeploymentData> deploymentDataList) {
        if (LivenessManager.getInstance().getLivenessStatus().getIsAlive() && !PropertiesUtils.isLocal()) {
            return Observable.fromIterable(deploymentDataList)
                    .flatMapSingle(this::getModuleDef)
                    .toList()
                    .map(this::buildRuntimeDeploymentMessage)
                    .flatMap(rdm -> Json.encode(rdm).toSingle())
                    .doOnSuccess(this::sendRuntimeDeploymentMessage)
                    .ignoreElement();
        } else {
            // Liveness is failed, do not send startup-complete message
            return Completable.complete();
        }
    }

    private void sendRuntimeDeploymentMessage(String payload) {
        sendRuntimeDeploymentMessageAsync(payload)
                .doOnComplete(() -> runtimeStartupCompleteMsg.set(payload))
                .subscribeOn(Schedulers.io())
                .subscribe();
    }

    private Completable sendRuntimeDeploymentMessageAsync(String payload) {
        AtomicReference<String> messageType = new AtomicReference<>("");
        int maxPublishAttempts = 10;

        ExponentialRetryRx retry = ExponentialRetryRx.builder()
                .withFixedDelay(10000L)
                .withMaximumRetryCount(maxPublishAttempts)
                .withDoOnError((ex, retryCount) ->
                        kernelLogger.error(String.format("Failed to publish startup message [%s], retry %d/%d",
                                messageType.get(), retryCount, maxPublishAttempts), ex))
                .build();

        return MessageClientRegistry.getProvider().getClient()
                .flatMapCompletable(client ->
                        Completable.defer(() -> {
                            HeaderContextV2 headerContext = new HeaderContextV2()
                                    .withTimestamp(utcNow())
                                    .withOwnerId(PROMETHEUS_OWNER_ID)
                                    .withAuthzToken("");
                            HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2()
                                    .withEventName(StringUtils.EMPTY)
                                    .withLicensePlate(kernelLogger.createChildLogger().getLicensePlate())
                                    .withDataspace("default")
                                    .withContextualOwner(PROMETHEUS_OWNER_ID)
                                    .withContext(headerContext);
                            messageType.set("environment-manager:msg-runtime-startup-complete:v3");
                            kernelLogger.info("Runtime startup message [{}] : {}", messageType.get(), payload);
                            return client.publishFactUnsafe(header, messageType.get(), payload);
                        })
                        .doOnComplete(() -> kernelLogger.info("Published startup message [{}]", messageType.get()))
                        .retryWhen(retry)
                );
    }

    private Single<DeploymentData> getModuleDef(DeploymentData dd) {
        var moduleDef = dd.getModuleContext().getModuleType() == ModuleType.JAVASCRIPT
                ? getJsModuleDef(dd)
                : getJavaModuleDef(dd);

        return moduleDef
                .doOnSuccess(json -> kernelLogger.info("Read opus-module-def for module [{}] : {}",
                        dd.getModuleContext().getModuleName(), json))
                .map(dd::withModuleDefJson);
    }

    private Single<String> getJsModuleDef(DeploymentData dd) {
        String filename = "opus-module-def.yaml";
        return readModuleDefFile(dd, filename)
                .flatMap(yml -> Yaml.decodeValue(yml, TypeReferences.MAP_STRING_OBJECT).toSingle())
                .map(map -> new JsonObject(map).toString())
                .onErrorResumeNext(ex -> Single.just("{}"));
    }

    private Single<String> getJavaModuleDef(DeploymentData dd) {
        String filename = "opus-module-def.json";
        return readModuleDefFile(dd, filename)
                .flatMap(yml -> Json.decodeValue(yml, TypeReferences.MAP_STRING_OBJECT).toSingle())
                .map(map -> new JsonObject(map).toString())
                .onErrorResumeNext(ex -> Single.just("{}"));
    }

    private Single<String> readModuleDefFile(DeploymentData dd, String filename) {
        Path filePath = dd.getExpandedPath().resolve(filename);
        kernelLogger.info("Reading module definition file [{}]", filePath.toString());
        return Single.just(filePath)
                .map(Path::toFile)
                .filter(File::exists)
                .map(File::toURI)
                .map(uri -> IOUtils.toString(uri, Charset.defaultCharset()))
                .switchIfEmpty(Single.just("{}"))
                .doOnError(ex -> kernelLogger.warn("Unable to load [" + filePath + "]", ex));
    }

    private EnvironmentManagerRuntimeDeploymentDefinitionV2 buildRuntimeDeploymentMessage(
            List<DeploymentData> deploymentDataList) {

        EnvironmentManagerRuntimeDeploymentDefinitionV2 runtimeDeploymentDefinition =
                new EnvironmentManagerRuntimeDeploymentDefinitionV2()
                        .withOwnerId(PROMETHEUS_OWNER_ID)
                        .withContextualOwnerId(PROMETHEUS_OWNER_ID)
                        .withData(new Data()
                                .withDeploymentName(deploymentConfig.getDeploymentName())
                                .withDeploymentTag(deploymentConfig.getDeploymentTag()));

        var applications = runtimeDeploymentDefinition.getData()
                .getApplications();

        deploymentDataList.forEach(dd -> {
            var moduleContext = dd.getModuleContext();
            var appDefOpt = applications.stream()
                    .filter(app -> app.getApplicationIdentifier().equals(moduleContext.getApplicationId()))
                    .findFirst();

            RuntimeApplicationDefinitionTypeDefinition appDef;
            if (appDefOpt.isPresent()) {
                appDef = appDefOpt.get();
            } else {
                appDef = new RuntimeApplicationDefinitionTypeDefinition()
                        .withApplicationIdentifier(moduleContext.getApplicationId());
                applications.add(appDef);
            }

            List<RuntimeModuleInformationTypeDefinition> moduleInformationList;
            var modManifestOpt = appDef.getManifests().stream()
                    .filter(mod -> mod.getManifestIdentifier().equals(moduleContext.getManifestId()))
                    .findFirst();
            if (modManifestOpt.isPresent()) {
                moduleInformationList = modManifestOpt.get().getModuleInformation();
            } else {
                RuntimeModuleManifestTypeDefinition moduleManifest = new RuntimeModuleManifestTypeDefinition()
                        .withManifestIdentifier(moduleContext.getManifestId())
                        .withProjectIdentifier(moduleContext.getProjectId());
                appDef.getManifests().add(moduleManifest);
                moduleInformationList = moduleManifest.getModuleInformation();
            }

            RuntimeModuleInformationTypeDefinition moduleInfo = new RuntimeModuleInformationTypeDefinition()
                    .withBuildName(moduleContext.getBuildName())
                    .withModuleName(moduleContext.getModuleName())
                    .withOpusModuleDefJson(dd.getModuleDefJson());

            moduleInformationList.add(moduleInfo);
        });

        return runtimeDeploymentDefinition;
    }

    private static class DeploymentIdAndIsoGroup {

        private final String deploymentId;
        private final String isoGroup;

        DeploymentIdAndIsoGroup(String deploymentId, String isoGroup) {
            this.deploymentId = deploymentId;
            this.isoGroup = isoGroup;
        }

        public String getDeploymentId() {
            return deploymentId;
        }

        public String getIsoGroup() {
            return isoGroup;
        }
    }
}
