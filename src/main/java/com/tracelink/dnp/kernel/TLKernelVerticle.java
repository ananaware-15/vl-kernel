package com.tracelink.dnp.kernel;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.MessageClient;
import com.tracelink.dnp.adminutils.sdk.EnvironmentUtils;
import com.tracelink.dnp.adminutils.sdk.PropertiesUtils;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.kernel.configs.ApplicationConfig;
import com.tracelink.dnp.kernel.configs.DeployConfigUtil;
import com.tracelink.dnp.kernel.configs.DeploymentConfig;
import com.tracelink.dnp.pojos.environmentmanager.runtimedeploymentdefinitionv1.EnvironmentManagerRuntimeDeploymentDefinitionV1;
import com.tracelink.dnp.pojos.environmentmanager.runtimedeploymentdefinitionv1.RuntimeApplicationDefinitionTypeDefinition;
import com.tracelink.dnp.pojos.environmentmanager.runtimedeploymentdefinitionv1.RuntimeModuleInformationTypeDefinition;
import com.tracelink.dnp.pojos.environmentmanager.runtimedeploymentdefinitionv1.RuntimeModuleManifestTypeDefinition;
import com.tracelink.dnp.pojos.environmentmanager.runtimedeploymentdefinitionv1.RuntimeModuleVersionTypeDefinition;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.TLApplicationVerticle;
import com.tracelink.dnp.sdk.TLBaseVerticle;
import com.tracelink.dnp.sdk.config.ModuleConfigMonitor;
import com.tracelink.dnp.sdk.config.TLConfigRetriever;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.exceptions.TooManyRetriesException;
import com.tracelink.dnp.sdk.health.check.ApplicationHealthCheck;
import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import com.tracelink.dnp.sdk.health.liveness.LivenessStatus;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.TitleBanner;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import com.tracelink.dnp.utils.parser.Yaml;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.functions.BiFunction;
import io.reactivex.schedulers.Schedulers;
import io.reactivex.subjects.PublishSubject;
import io.reactivex.subjects.SingleSubject;
import io.vertx.config.ConfigChange;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Verticle;
import io.vertx.core.impl.JavaVerticleFactory;
import io.vertx.core.impl.VerticleManager;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.http.HttpServer;
import io.vertx.reactivex.ext.healthchecks.HealthCheckHandler;
import io.vertx.reactivex.ext.healthchecks.HealthChecks;
import io.vertx.reactivex.ext.web.Router;
import io.vertx.reactivex.ext.web.RoutingContext;
import io.vertx.reactivex.micrometer.PrometheusScrapingHandler;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;

import java.io.File;
import java.nio.charset.Charset;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.tracelink.dnp.utils.DnpUtils.utcNow;

public class TLKernelVerticle extends TLBaseVerticle {

    private static String bucket_name = "";
    private final String currentDir = System.getProperty("user.dir");
    private static final String JS_ARTIFACT_BUCKET = "jsArtifactBucket";
    private static final String DEFAULT_JS_BUCKET = StringUtils.join(
            EnvironmentUtils.getValue("CLUSTER", "devkubvir"), "-",
            EnvironmentUtils.getNamespace(), "-dnp-static");
    private final Map<String, Pair<String, String>> deploymentIds = Maps.newHashMap();
    private static DeploymentConfig deploymentConfig;
    private static ContextLogger kernelLogger;
    final ConfigChange configChangeItem = new ConfigChange();
    private Router router;
    private PublishSubject<ConfigChange> configChangePublisher;

    private MPFMessagePipelineManagerRegistry pipelineManagerRegistry;
    private TLMessageHandlerRegistry messageHandlerRegistry;
    private TLLoaderManager loaderManager = new TLLoaderManager();


    private static Maybe<DeploymentData> expandJarToTmpDir(DeploymentData dd) {
        return ResourceUtils.expandJarToTempDirectory(dd.artifactPath())
                .toMaybe()
                .map(Path::toAbsolutePath)
                .map(Path::normalize)
                .map(dd::setExpandedPath);
    }

    private static Maybe<DeploymentData> createTemplateVerticle(DeploymentData dd) {
        return ResourceUtils.createTemplateVerticle(dd.expandArtifactToTempDirectory())
                .map(dd::setTemplateVerticle)
                .toMaybe();
    }

    protected String getVerticleName() {
        return getClass().getSimpleName();
    }

    @Override
    public Completable rxUnRegisterConsumers() {
        return Completable.complete();
    }

    @Override
    protected Completable onStartup() {

        if (kernelLogger == null) {
            kernelLogger = Utils.createLogger("default", "kernelLogger", "prometheus",
                    TLKernelVerticle.class, baseLogger.getLicensePlate(), moduleContext);
        }

        DeployConfigUtil.setLogger(kernelLogger);

        setupConfigChange();

        initMessageRegistries();

        // Initialize WV clients cache
        WorldviewClientsCache.getInstance().init(vertx);

        // Retrieve and process configuration
        TLConfigRetriever tlConfigRetriever = new TLConfigRetriever(vertx, kernelLogger);
        tlConfigRetriever.initialize(this::onConfigChange);
        tlConfigRetriever.rxGetConfig()
                .doOnSuccess(x -> TitleBanner.logSection(kernelLogger, "BEGIN MODULE DEPLOYMENT"))
                .doOnSuccess(x -> kernelLogger.info("Config retrieved: {}", x.encodePrettily()))
                .doOnError(e -> kernelLogger.error("Failed to retrieve config", e))
                .flatMap(this::processConfig)
                .doOnSuccess(x -> kernelLogger.info("Done processing config, {} modules deployed", x.size()))
                .doOnError(ex -> kernelLogger.error("Failed to process config", ex))
                .flatMapCompletable(this::publishStartupMessage)
                .doFinally(() -> TitleBanner.logSection(kernelLogger, "DONE MODULE DEPLOYMENT"))
                .subscribeOn(Schedulers.io())
                .subscribe();

        router = Router.router(vertx);

        // TODO Needs to be revisited, this is a simple health check to start
        HealthCheckHandler healthCheckHandler = HealthCheckHandler.createWithHealthChecks(HealthChecks.create(vertx));
        router.get("/health").handler(healthCheckHandler);

        router.get("/metrics").handler(PrometheusScrapingHandler.create());

        router.get("/applications").handler(this::getApplications);

        router.get("/reload").handler(this::sendReload);

        router.get("/alive").handler(this::getAlive);

        router.get("/ready").handler(this::getReady);

        HttpServer server = vertx.createHttpServer();
        server.requestHandler(router)
                .rxListen(Integer.parseInt(System.getProperty("port", "9000")))
                .subscribe(x -> {
                    kernelLogger.info("Hello! " + x.toString());
                });

        return Completable.complete();
    }

    @Override
    protected Completable onStop() {
        kernelLogger.info("shutdown of base verticle triggered");
        // When a module is deployed locally with sdk
        // When Deployed in the cluster  shutdown will get  triggered in vl-kernel
        List<String> applicationIds = deploymentConfig.getAppsConfig()
                .getApps()
                .stream()
                .filter(Objects::nonNull)
                .map(ApplicationConfig::getApplicationId)
                .filter(StringUtils::isNotEmpty)
                .collect(Collectors.toList());

        if (applicationIds.isEmpty()) {
            kernelLogger.info("Empty Application List!! Time to shutdown node hazelcast connection");
            // https://github.com/vert-x3/vertx-hazelcast/issues/38
            return vertx.rxClose()
                    .doOnComplete(() -> {
                        kernelLogger.info("Vertx instance has been closed");
                        kernelLogger.info("ThreadHelper has been terminated");
                    });
        } else {
            return Completable.complete();
        }
    }

    private void getReady(RoutingContext routingContext) {
        String healthCheckStatus = ApplicationHealthCheck.getHealthCheckStatus();
        routingContext.response().setStatusCode(200).end(healthCheckStatus);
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

    private void getApplications(RoutingContext routingContext) {
        routingContext.response().end(deploymentIds.keySet().stream().collect(Collectors.joining(", ")));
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

    @Override
    public Completable registerConsumers() {
        if (kernelLogger == null) {
            kernelLogger = Utils.createLogger("default", "kernelLogger", "prometheus",
                    TLKernelVerticle.class, baseLogger.getLicensePlate(), moduleContext);

        }
        return Completable.complete();
    }

    private void setupConfigChange() {
        configChangePublisher = PublishSubject.create();
        configChangePublisher.concatMapSingle(this::handleConfigChange).subscribe();
    }

    private void initMessageRegistries() {
        pipelineManagerRegistry = new MPFMessagePipelineManagerRegistry();
        messageHandlerRegistry = new TLMessageHandlerRegistry();
    }

    private void onConfigChange(ConfigChange configChange) {
        if (!configChange.getNewConfiguration().isEmpty()) {
            configChangePublisher.onNext(configChange);
        }
    }

    private Single<List<String>> handleConfigChange(ConfigChange configChange) {
        configChangeItem.setPreviousConfiguration(configChange.getPreviousConfiguration());
        configChangeItem.setNewConfiguration(configChange.getNewConfiguration());
        kernelLogger.info("onConfigChange : new  : {}", configChange.getNewConfiguration().toString());
        kernelLogger.info("onConfigChange : prev : {}", configChange.getPreviousConfiguration().toString());

        getKernelConfig(configChange.getNewConfiguration());

        List<ModuleContext> moduleContextList = Optional.of(configChange)
                .map(ConfigChange::getNewConfiguration)
                .map(this::getModuleContextList)
                .orElse(Lists.newArrayList());

        List<String> artifactList = moduleContextList
                .stream()
                .map(this::getArtifactNameUnique)
                .collect(Collectors.toList());

        List<String> undeployList = deploymentIds.keySet().stream()
                .filter(depKey -> !artifactList.contains(depKey))
                .collect(Collectors.toList());

        Set<String> deployArtifactList = artifactList.stream()
                .filter(name -> !deploymentIds.containsKey(name))
                .collect(Collectors.toSet());

        kernelLogger.info("Artifacts in new config: {}", artifactList);
        kernelLogger.info("Artifacts to undeploy: {}", undeployList);
        kernelLogger.info("Artifacts to deploy: {}", deployArtifactList);

        List<ModuleContext> deployList = moduleContextList
                .stream()
                .filter(moduleContext -> deployArtifactList.contains(getArtifactNameUnique(moduleContext)))
                .collect(Collectors.toList());

        var undeployWork = Observable.fromIterable(undeployList)
                .map(key -> Pair.of(key, deploymentIds.get(key).getLeft()))
                .flatMapSingle(pair -> vertx.rxUndeploy(pair.getRight()).toSingle(pair::getLeft))
                .doOnNext(depName -> {
                    var depId = deploymentIds.get(depName).getKey();
                    loaderManager.removeByDeploymentId(depId);
                    deploymentIds.remove(depName);
                })
                .toList()
                .doOnSuccess(succ -> kernelLogger.info("Undeployed all verticles from the list: size: {}",
                        succ.size()))
                .doOnError(err -> kernelLogger.error("Error while undeploying verticle:", err));

        var deployWork = Flowable.fromIterable(deployList)
                .parallel()
                .runOn(Schedulers.io())
                .flatMap(mod -> deployVerticle(mod).toFlowable())
                .map(Pair::getLeft)
                .map(DeploymentData::deploymentId)
                .sequential()
                .toList()
                .doOnSuccess(succ -> kernelLogger.info("Deployed all verticles from the list: size: {}",
                        succ.size()))
                .doOnError(err -> kernelLogger.error("Error while deploying verticle:", err));

        var configNotifyWork = Observable.fromIterable(moduleContextList)
                .flatMapCompletable(ctx -> ModuleConfigMonitor.notify(ctx, getModuleConfigMap(ctx)));

        return undeployWork.flatMap(x -> deployWork)
                .flatMap(x -> configNotifyWork.toSingle(() -> x))
                .doOnSuccess(ids -> kernelLogger.info("onConfigChange : Finished applying config changes"));
    }

    private Single<List<DeploymentData>> processConfig(JsonObject config) {
        return Single.just(config)
                .doOnSuccess(configChangeItem::setNewConfiguration)
                .doOnSuccess(this::getKernelConfig)
                .map(this::getModuleContextList)
                .flatMap(modules -> Flowable.fromIterable(modules)
                        .parallel()
                        .runOn(Schedulers.io())
                        .flatMap(mod -> deployVerticle(mod).toFlowable())
                        .map(Pair::getLeft)
                        .sequential()
                        .toList());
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

        List<ModuleContext> moduleContextList =
                Optional.ofNullable(config)
                        .map(DeployConfigUtil::parseConfig)
                        .filter(DeployConfigUtil::deploymentConfigCheckNull)
                        .map(deployConfig -> {
                            deploymentConfig = deployConfig;
                            return deploymentConfig.getAppsConfig().getApps();
                        })
                        .stream()
                        .flatMap(Collection::stream)
                        .filter(DeployConfigUtil::isAppConfigValid)
                        .map(DeployConfigUtil::createModuleContexts)
                        .flatMap(Collection::stream)
                        .collect(Collectors.toList());

        if (moduleContextList.isEmpty()) {
            kernelLogger.warn("empty list for module to deploy, something wrong?");
        }
        return moduleContextList;
    }

    private void storeDeploymentId(String artifact,
                                   Pair<DeploymentData, String> deploymentAndIsoGroup,
                                   ContextLogger logger) {
        Pair<String, String> deploymentIdAndIsoGroup =
                Pair.of(deploymentAndIsoGroup.getLeft().deploymentId, deploymentAndIsoGroup.getRight());

        logger.info(String.format("Deployment ID [%s], Iso Group [%s]",
                deploymentIdAndIsoGroup.getLeft(), deploymentIdAndIsoGroup.getRight()));
        deploymentIds.put(artifact, deploymentIdAndIsoGroup);
    }

    private void processDeploymentResult(String artifact,
                                         Pair<DeploymentData, String> result,
                                         ContextLogger logger) {
        logger.info("Deployment succeeded for " + artifact);
        storeDeploymentId(artifact, result, logger);
    }

    private Single<Pair<DeploymentData, String>> invokeDeploy(ModuleContext moduleContext,
                                                              String artifact,
                                                              ContextLogger logger) {
        final String isoGroup = UUID.randomUUID().toString();
        logger.info("Starting deployment [{}]", artifact);

        return Try.of(DeploymentData::new)
                .map(dd -> dd.setModuleContext(moduleContext))
                .map(dd -> dd.setArtifactName(artifact))
                .map(dd -> dd.setArtifactLocation(currentDir + "/" + artifact))
                .map(dd -> dd.setArtifact(new File(dd.artifactLocation())))
                .toMaybe()
                .flatMap(TLKernelVerticle::expandJarToTmpDir)
                .flatMap(TLKernelVerticle::createTemplateVerticle)
                .map(dd -> createDeploymentOptions(isoGroup, dd, logger))
                .flatMapSingle(dd -> vertxDeployVerticle(dd, logger))
                .map(dd -> Pair.of(dd, isoGroup))
                .doOnSuccess(res -> logger.info("Finished deploying [{}]", artifact))
                .doOnError(e -> logger.error("Error in deploying verticle [" + artifact + "]", e));
    }

    private DeploymentData createDeploymentOptions(String isoGroup,
                                                   DeploymentData deploymentData,
                                                   ContextLogger logger) {
        Path paths = deploymentData.expandArtifactToTempDirectory();
        JsonObject jsonDepOptions = new JsonObject();
        deploymentData.setIsoGroup(isoGroup);
        deploymentData.setExtraClasspath(Collections.singletonList(paths.toString()));
        var depOptions = new DeploymentOptions(jsonDepOptions)
                .setConfig(createDeploymentOptionsConfig(deploymentData, logger));
        return deploymentData.setDeploymentOptions(depOptions);
    }

    private JsonObject createDeploymentOptionsConfig(DeploymentData deploymentData, ContextLogger logger) {

        String jarLocation = deploymentData.artifactLocation();
        Path paths = deploymentData.expandArtifactToTempDirectory();
        ModuleContext moduleContext = deploymentData.moduleContext();
        Map<String, Object> moduleConfigMap = getModuleConfigMap(moduleContext);

        JsonObject config = new JsonObject()
                .put("jar", jarLocation)
                .put("deployedAt", paths.toString())
                .put("deploymentName", deploymentConfig.getDeploymentName())
                .put("deploymentTag", deploymentConfig.getDeploymentTag())
                .put("moduleName", moduleContext.getModuleName())
                .put("moduleType", moduleContext.getModuleType().name())
                .put("provider", moduleContext.getProvider())
                .put("buildName", moduleContext.getBuildName())
                .put("appName", moduleContext.getAppName())
                .put("applicationId", moduleContext.getApplicationId())
                .put("manifestId", moduleContext.getManifestId())
                .put("appversionId", moduleContext.getAppversionId())
                .put("aws", moduleContext.getAws())
                .put("moduleConfigMap", moduleConfigMap);

        logger.info("Config to deploy module is: " + config.toString());

        return config;
    }

    private Map<String, Object> getModuleConfigMap(ModuleContext moduleContext) {

        Map<String, Object> moduleConfigMap =
                Optional.ofNullable(moduleContext.getConfigMap()).orElse(Maps.newHashMap());

        Optional.ofNullable(moduleContext.getConfigs())
                .orElseGet(Collections::emptyList)
                .stream()
                .filter(cfg -> StringUtils.isNoneEmpty(cfg.getName(), cfg.getValue()))
                .forEach(cfg -> moduleConfigMap.put(cfg.getName(), cfg.getValue()));

        return moduleConfigMap;
    }

    private Single<Pair<DeploymentData, String>> deployVerticle(ModuleContext moduleContext) {
        ContextLogger logger = kernelLogger.createChildLogger();
        var artifact = getArtifactName(moduleContext);
        return downloadArtifactFromBucket(artifact, moduleContext, logger)
                .flatMap(targetName -> invokeDeploy(moduleContext, targetName, logger)
                        .doOnSuccess(res -> processDeploymentResult(targetName, res, logger)))
                .doOnError(e -> logger.error("Error in deploying verticle", e));
    }

    private void buildDownloadRequest(String name, GetObjectRequest.Builder gor, ModuleContext moduleContext) {
        String bucket = bucket_name;
        if (moduleContext.getModuleType() == ModuleType.JAVASCRIPT) {
            bucket = Try.ofNullable(moduleContext.getConfigMap().get(JS_ARTIFACT_BUCKET))
                    .map(Object::toString)
                    .orElse(DEFAULT_JS_BUCKET);
        }

        gor.key(name).bucket(bucket);
    }

    /**
     * <p>This method download jar from a given bucket.
     * </p>
     *
     * @param artifact      download jar from bucket
     * @param moduleContext ModuleContext
     * @param logger        Context logger
     * @return Returns artifact target name
     */
    private Single<String> downloadArtifactFromBucket(String artifact,
                                                      ModuleContext moduleContext,
                                                      ContextLogger logger) {
        logger.info("Downloading {} artifact [{}]", moduleContext.getModuleType(), artifact);

        var cred = DefaultCredentialsProvider.builder()
                .build();

        final S3AsyncClient s3 = S3AsyncClient.builder()
                .credentialsProvider(cred).region(Region.US_EAST_1).build();

        String targetName = getArtifactNameUnique(moduleContext);
        File outputFile = new File(currentDir + "/" + targetName);
        if (outputFile.exists()) {
            logger.info("File {} exists, skipping download", artifact);
            return Single.just(targetName);
        } else {
            return Single.fromCallable(() -> outputFile.getParentFile().mkdirs())
                    .flatMap(x -> getFile(moduleContext, s3, artifact, outputFile, logger))
                    .doOnSuccess(file -> logger.info("Downloaded [{}] to [{}]",
                            artifact, file.getAbsolutePath()))
                    .doOnError(ex -> logger.error("Failed to download [" + artifact + "]", ex))
                    .map(file -> targetName);
        }
    }

    private Single<File> getFile(ModuleContext moduleContext,
                                 S3AsyncClient s3,
                                 String jarName,
                                 File outputFile,
                                 ContextLogger logger) {
        logger.info("Attempting download [{}] to [{}]", jarName, outputFile.getAbsolutePath());
        var getFuture =
                s3.getObject(builder -> buildDownloadRequest(jarName, builder, moduleContext),
                        AsyncResponseTransformer.toFile(outputFile));
        return RxUtils.fromFuture(getFuture)
                .observeOn(Schedulers.io())
                .map(resp -> outputFile);
    }


    private Single<DeploymentData> vertxDeployVerticle(DeploymentData dd, ContextLogger logger) {
        var jvf = new JavaVerticleFactory();
        jvf.init(vertx.getDelegate());
        TLLoaderManager.ClassLoaderHolder holder = loaderManager.getClassLoader(dd);
        ClassLoader loader = holder != null ? holder.loader : getCurrentClassLoader();

        final Promise<Callable<Verticle>> p = Promise.promise();
        try {
            jvf.createVerticle(dd.javaDeploymentName(), loader, p);
        } catch (Exception e) {
            return Single.error(e);
        }
        return fromFuture(p.future())
                .map(Callable::call)
                .map(verticle -> (TLApplicationVerticle) verticle)
                .doOnSuccess(verticle -> verticle.setMessageRegistries(pipelineManagerRegistry,
                        messageHandlerRegistry))
                .flatMap(verticle -> vertx.rxDeployVerticle(verticle, dd.deploymentOptions))
                .doOnSuccess(id -> {
                    if (holder != null) {
                        holder.setDeploymentId(id);
                    }
                })
                .map(dd::setDeploymentId)
                .doOnError(err -> logger.error("Error While Deploying Verticle: [" + dd.artifactName + "]", err))
                .retryWhen((Flowable<Throwable> flowable) -> flowable.take(3).delay(2000, TimeUnit.MILLISECONDS));
    }

    private Completable publishStartupMessage(List<DeploymentData> deploymentDataList) {
        return Observable.fromIterable(deploymentDataList)
                .flatMapSingle(this::getModuleDef)
                .toList()
                .map(this::buildRuntimeDeploymentMessage)
                .flatMap(rdm -> Json.encode(rdm).toSingle())
                .doOnSuccess(this::sendRuntimeDeploymentMessage)
                .ignoreElement();
    }

    private void sendRuntimeDeploymentMessage(String payload) {
        String messageType = "environment-manager:msg-runtime-startup-complete:v1";
        int maxPublishAttempts = 2000;

        BiFunction<Throwable, Integer, Pair<Throwable, Integer>> onRetry = (ex, retryCount) -> {
            String msg = String.format("Failed to publish startup message [%s], retry %d/%d",
                    messageType, retryCount, maxPublishAttempts);
            kernelLogger.error(msg, ex);
            if (retryCount >= maxPublishAttempts || PropertiesUtils.isLocal()) {
                throw new TooManyRetriesException(ex);
            }
            return Pair.of(ex, retryCount);
        };

        Single.just(payload)
                .flatMapCompletable(pl -> {
                    HeaderContextV2 headerContext = new HeaderContextV2()
                            .withTimestamp(utcNow())
                            .withOwnerId(GlobalConstants.PROMETHEUS_OWNER_ID)
                            .withAuthzToken("");

                    HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2()
                            .withEventName(StringUtils.EMPTY)
                            .withLicensePlate(kernelLogger.createChildLogger().getLicensePlate())
                            .withDataspace("default")
                            .withContext(headerContext);

                    kernelLogger.info("Ready startup message [{}] : {}", messageType, payload);
                    return MessageClient.publishFactUnsafe(header, messageType, payload);
                })
                .doOnComplete(() -> kernelLogger.info("Published startup message [{}]", messageType))
                .retryWhen(e -> e.zipWith(Flowable.range(1, maxPublishAttempts), onRetry)
                        .delay(10, TimeUnit.SECONDS)
                        .flatMap(pair -> Flowable.just(pair.getRight())))
                .subscribeOn(Schedulers.io())
                .subscribe();
    }

    private Single<DeploymentData> getModuleDef(DeploymentData dd) {
        var moduleDef = dd.moduleContext.getModuleType() == ModuleType.JAVASCRIPT
                ? getJsModuleDef(dd)
                : getJavaModuleDef(dd);

        return moduleDef
                .doOnSuccess(json -> kernelLogger.info("Read opus-module-def for module [{}] : {}",
                        dd.moduleContext.getModuleName(), json))
                .map(dd::setModuleDefJson);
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
        Path filePath = dd.expandArtifactToTempDirectory.resolve(filename);
        kernelLogger.info("Reading module definition file [{}]", filePath.toString());
        return Single.just(filePath)
                .map(Path::toFile)
                .filter(File::exists)
                .map(File::toURI)
                .map(uri -> IOUtils.toString(uri, Charset.defaultCharset()))
                .switchIfEmpty(Single.just("{}"))
                .doOnError(ex -> kernelLogger.warn("Unable to load [" + filePath.toString() + "]", ex));
    }

    private EnvironmentManagerRuntimeDeploymentDefinitionV1 buildRuntimeDeploymentMessage(
            List<DeploymentData> deploymentDataList) {

        EnvironmentManagerRuntimeDeploymentDefinitionV1 runtimeDeploymentDefinition =
                new EnvironmentManagerRuntimeDeploymentDefinitionV1();

        var applications = runtimeDeploymentDefinition.getData()
                .withDeploymentName(deploymentConfig.getDeploymentName())
                .withDeploymentTag(deploymentConfig.getDeploymentTag())
                .getApplications();

        deploymentDataList.forEach(dd -> {
            var moduleContext = dd.moduleContext;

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
            if (StringUtils.isNotEmpty(moduleContext.getAppversionId())) {
                var modVersionOpt = appDef.getVersions().stream()
                        .filter(mod -> mod.getApplicationVersionIdentifier().equals(moduleContext.getAppversionId()))
                        .findFirst();
                if (modVersionOpt.isPresent()) {
                    moduleInformationList = modVersionOpt.get().getModuleInformation();
                } else {
                    RuntimeModuleVersionTypeDefinition moduleVersion = new RuntimeModuleVersionTypeDefinition()
                            .withApplicationVersionIdentifier(moduleContext.getAppversionId());
                    appDef.getVersions().add(moduleVersion);
                    moduleInformationList = moduleVersion.getModuleInformation();
                }
            } else {
                var modManifestOpt = appDef.getManifests().stream()
                        .filter(mod -> mod.getManifestIdentifier().equals(moduleContext.getManifestId()))
                        .findFirst();
                if (modManifestOpt.isPresent()) {
                    moduleInformationList = modManifestOpt.get().getModuleInformation();
                } else {
                    RuntimeModuleManifestTypeDefinition moduleManifest = new RuntimeModuleManifestTypeDefinition()
                            .withManifestIdentifier(moduleContext.getManifestId());
                    appDef.getManifests().add(moduleManifest);
                    moduleInformationList = moduleManifest.getModuleInformation();
                }
            }

            RuntimeModuleInformationTypeDefinition moduleInfo = new RuntimeModuleInformationTypeDefinition()
                    .withBuildName(moduleContext.getBuildName())
                    .withModuleName(moduleContext.getModuleName())
                    .withOpusModuleDefJson(dd.moduleDefJson);

            moduleInformationList.add(moduleInfo);
        });

        return runtimeDeploymentDefinition;
    }

    /**
     * Returns current class loader if exists, gets it if not.
     *
     * @return Current class loader.
     */
    public static ClassLoader getCurrentClassLoader() {
        ClassLoader cl = Thread.currentThread().getContextClassLoader();
        if (cl == null) {
            cl = VerticleManager.class.getClassLoader();
        }
        return cl;
    }

    /**
     * Converts a future to a single
     *
     * @param future Future to convert
     * @param <T>    Type of the future
     * @return Single of same type as future
     */
    private static <T> Single<T> fromFuture(Future<T> future) {
        SingleSubject<T> cs = SingleSubject.create();
        future.onComplete(result -> {
            if (result.failed()) {
                cs.onError(result.cause());
            } else {
                cs.onSuccess(result.result());
            }
        });
        return cs;
    }

    private String getArtifactName(ModuleContext moduleContext) {
        return moduleContext.getModuleType() == ModuleType.JAVASCRIPT
                ? moduleContext.getJsFile()
                : moduleContext.getJar();
    }

    private String getArtifactNameUnique(ModuleContext moduleContext) {
        String id = "_" + StringUtils.defaultIfEmpty(moduleContext.getManifestId(), moduleContext.getAppversionId());
        String artifactName = getArtifactName(moduleContext);
        return artifactName.replaceFirst("(\\.\\w{2,3})$", id + "$1");
    }

    static class DeploymentData {

        private DeploymentOptions deploymentOptions;
        private String artifactName;
        private File artifact;
        private Path expandArtifactToTempDirectory;
        private String templateVerticle;
        private String artifactLocation;
        private String isoGroup;
        private List<String> extraClasspath;
        private ModuleContext moduleContext;
        private String deploymentId;
        private String moduleDefJson;

        public ModuleContext moduleContext() {
            return moduleContext;
        }

        public DeploymentData setIsoGroup(String isoGroup) {
            this.isoGroup = isoGroup;
            return this;
        }

        public DeploymentData setExtraClasspath(List<String> extraClasspath) {
            this.extraClasspath = extraClasspath;
            return this;
        }

        public DeploymentData setModuleContext(ModuleContext moduleContext) {
            this.moduleContext = moduleContext;
            return this;
        }


        public DeploymentData setDeploymentOptions(DeploymentOptions deploymentOptions) {
            this.deploymentOptions = deploymentOptions;
            return this;
        }

        public DeploymentData setArtifact(File artifact) {
            this.artifact = artifact;
            return this;
        }

        public String artifactPath() {
            return artifact.getPath();
        }

        public DeploymentData setExpandedPath(Path expandArtifactToTempDirectory) {
            this.expandArtifactToTempDirectory = expandArtifactToTempDirectory;
            return this;
        }

        public String isoGroup() {
            return isoGroup;
        }

        public List<String> extraClasspath() {
            return extraClasspath;
        }

        public Path expandArtifactToTempDirectory() {
            return expandArtifactToTempDirectory;
        }

        public DeploymentData setTemplateVerticle(String templateVerticle) {
            this.templateVerticle = templateVerticle;
            return this;
        }

        public DeploymentData setArtifactLocation(String artifactLocation) {
            this.artifactLocation = artifactLocation;
            return this;
        }

        public String artifactLocation() {
            return artifactLocation;
        }

        public DeploymentData setArtifactName(String artifactName) {
            this.artifactName = artifactName;
            return this;
        }

        public DeploymentData setDeploymentId(String deploymentId) {
            this.deploymentId = deploymentId;
            return this;
        }

        public String deploymentId() {
            return deploymentId;
        }

        public DeploymentData setModuleDefJson(String moduleDefJson) {
            this.moduleDefJson = moduleDefJson;
            return this;
        }

        public String javaDeploymentName() {
            return "java:" + templateVerticle;
        }
    }
}
