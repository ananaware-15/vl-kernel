package com.tracelink.dnp.kernel;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.kernel.cofigs.ApplicationConfig;
import com.tracelink.dnp.kernel.cofigs.DeployConfigUtil;
import com.tracelink.dnp.kernel.cofigs.DeploymentConfig;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.TLBaseVerticle;
import com.tracelink.dnp.sdk.config.ModuleConfigMonitor;
import com.tracelink.dnp.sdk.config.TLConfigRetriever;
import com.tracelink.dnp.sdk.context.DefaultContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.events.client.TLEventClient;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupRegistry;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.TLThreadHelper;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.subjects.PublishSubject;
import io.vertx.config.ConfigChange;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Promise;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.http.HttpServer;
import io.vertx.reactivex.ext.healthchecks.HealthCheckHandler;
import io.vertx.reactivex.ext.healthchecks.HealthChecks;
import io.vertx.reactivex.ext.web.Router;
import io.vertx.reactivex.ext.web.RoutingContext;
import io.vertx.reactivex.micrometer.PrometheusScrapingHandler;
import org.apache.commons.io.FileUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;

import java.io.File;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.utils.JsUtils.JS_DIRECTORY;
import static java.lang.String.format;

public class TLKernelVerticle extends TLBaseVerticle {

    private static String bucket_name = "";
    private static final String JS_MODULE = "js";
    private final String currentDir = System.getProperty("user.dir");
    private static final String JS_ARTIFACT_BUCKET = "jsArtifactBucket";
    private static final String DEFAULT_JS_BUCKET = StringUtils.join(EnvironmentUtils.getValue("cluster",
            "devkubvir"), "-", EnvironmentUtils.getNamespace(), "-dnp" + "-static");
    private final Map<String, Pair<String, String>> deploymentIds = Maps.newHashMap();
    private static DeploymentConfig deploymentConfig;
    private static ContextLogger kernelLogger;
    final ConfigChange configChangeItem = new ConfigChange();
    private Router router;
    private PublishSubject<ConfigChange> configChangePublisher;


    private static Maybe<DeploymentData> expandJarToTmpDir(Vertx vertx, DeploymentData dd, String moduleType) {
        return vertx.rxExecuteBlocking(promise -> {
            ResourceUtils.expandJarToTempDirectory(dd.jarPath())
                    .map(tempDirPath -> moveTempDirIfJs(tempDirPath, moduleType))
                    .map(Path::normalize)
                    .map(Path::toAbsolutePath)
                    .map(dd::setExpandedPath)
                    .onSuccess((Consumer<DeploymentData>) promise::complete)
                    .onFailure(promise::fail);
        });
    }

    /**
     * Using moveDirectoryToDirectory- it moves the temp directory within build/output/js. Reason since we don't have
     * unique module Names we can't rely of keeping the folder name same as module name, thus keeping the modules
     * under tmp directory but within build/output/js. Use case -> 3 manifest for one app
     * Ex1 manifest1 -> build/output/js/temp_dnp1032424001880085475/mod1
     *     manifest2 -> build/output/js/temp_dnp10655936865892420217/mod1
     *     manifest3 -> build/output/js/temp_dnp10655936865896134689/mod1
     * @param tempDirPath expanded path location
     * @param moduleType moduleTYpe
     * @return path based on moduleType
     */
    private static Path moveTempDirIfJs(Path tempDirPath, String moduleType) {
        if (!StringUtils.equalsIgnoreCase(moduleType, JS_MODULE)) {
            return tempDirPath;
        }
        Try.run(() -> FileUtils.moveDirectoryToDirectory(tempDirPath.toFile(), new File(JS_DIRECTORY), true))
                .onFailure(err -> kernelLogger.error("Error While moving tmp directory to js location", err));
        var finalModuleLocation = JS_DIRECTORY + "/" + tempDirPath.getFileName();
        return Path.of(finalModuleLocation);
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

        setupConfigChange();

        TLConfigRetriever tlConfigRetriever = new TLConfigRetriever(vertx, kernelLogger);
        tlConfigRetriever.initialize(this::onConfigChange);
        tlConfigRetriever.rxGetConfig()
                .doOnSuccess(x -> kernelLogger.info(format("Config retrieved: %s", x.encodePrettily())))
                .doOnSuccess(this::processConfig)
                .doOnError(e -> kernelLogger.error("Failed to retrieve config", e))
                .subscribe();

        // Initialize WV clients cache
        WorldviewClientsCache.getInstance().init(vertx);

        // TODO On change listener
        // tlConfigRetriever.registerListener();

        router = Router.router(vertx);

        // TODO Needs to be revisted, this is a simple health check to start
        HealthCheckHandler healthCheckHandler = HealthCheckHandler.createWithHealthChecks(HealthChecks.create(vertx));
        router.get("/health").handler(healthCheckHandler);

        router.get("/metrics").handler(PrometheusScrapingHandler.create());

        router.get("/applications").handler(this::getApplications);

        router.get("/events").handler(this::sendEvent);

        router.get("/reload").handler(this::sendReload);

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
                        TLThreadHelper.terminate();
                        kernelLogger.info("ThreadHelper has been terminated");
                    });
        } else {
            return Completable.complete();
        }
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

    private void sendEvent(RoutingContext routingContext) {
        final String eventName = routingContext.request().getParam("eventName");
        final Optional<String> message = Optional.ofNullable(routingContext.request().getParam("message"));
        if (eventName == null) {
            routingContext.response().end("an eventName is required");
        } else {

            TLObjectMessage tlmessage = new TLObjectMessage();
            tlmessage.setMessage(message.orElse("Tracelink"));
            var result = Try.of(() -> {
                        EventSupport eventSupport = new EventSupport();
                        HeadersInternalRequestHeaderV2 headers = eventSupport.createHeaders(eventName);
                        Context context = DefaultContext.builder()
                                .withEventHeaders(headers)
                                .withLogger(kernelLogger)
                                .withVertx(vertx)
                                .build();
                        TLEventClient tlEventClient = new TLEventClient(vertx,
                                PrefixLookupRegistry.getPrefixLookupManager(), headers, kernelLogger);
                        return Try.of(() -> tlEventClient.sendRx(eventName, context, tlmessage, TLObjectMessage.class)
                                .subscribe(
                                        (rslt) -> {
                                            routingContext.response()
                                                    .end("Message from application: " + rslt.getMessage());
                                        },
                                        (fail) -> {
                                            fail.printStackTrace();
                                            routingContext.response()
                                                    .setStatusCode(404)
                                                    .end("Error sending message: " + fail.getMessage());
                                        }));
                    }
            );

            if (result.isFailure()) {
                routingContext.response().setStatusCode(404).end("Error sending message: "
                        + result.getCause().getMessage());
            }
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

    private void onConfigChange(ConfigChange configChange) {
        configChangePublisher.onNext(configChange);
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

        moduleContextList.forEach(ctx -> ModuleConfigMonitor.notify(ctx.getModuleName(), getModuleConfigMap(ctx)));

        List<String> artifactList = moduleContextList
                .stream()
                .map(this::getArtifactName)
                .collect(Collectors.toList());

        List<String> undeployList = deploymentIds.keySet().stream()
                .filter(depKey -> !artifactList.contains(depKey))
                .collect(Collectors.toList());

        Set<String> deployArtifactList = artifactList.stream()
                .filter(name -> !deploymentIds.containsKey(name))
                .collect(Collectors.toSet());

        List<ModuleContext> deployList = moduleContextList
                .stream()
                .filter(moduleContext -> deployArtifactList.contains(getArtifactName(moduleContext)))
                .collect(Collectors.toList());

        var undeployWork = Observable.fromIterable(undeployList)
                .map(key -> Pair.of(key, deploymentIds.get(key).getLeft()))
                .flatMapSingle(pair -> vertx.rxUndeploy(pair.getRight()).toSingle(pair::getLeft))
                .doOnNext(deploymentIds::remove)
                .toList()
                .doOnSuccess(succ -> kernelLogger.info("Undeployed all verticles from the list: size: {}",
                        succ.size()))
                .doOnError(err -> kernelLogger.error("Error while undeploying verticle:", err));

        var deployWork = Observable.fromIterable(deployList)
                .flatMapSingle(this::deployVerticle)
                .map(Pair::getLeft)
                .toList()
                .doOnSuccess(succ -> kernelLogger.info("Deployed all verticles from the list: size: {}",
                        succ.size()))
                .doOnError(err -> kernelLogger.error("Error while deploying verticle:", err));

        return undeployWork.flatMap(x -> deployWork)
                .doOnSuccess(id -> kernelLogger.info("onConfigChange : Finished applying config changes"));
    }

    private void processConfig(JsonObject obj) {
        configChangeItem.setNewConfiguration(obj);

        getKernelConfig(obj);

        var deploys = getModuleContextList(obj)
                .stream()
                .map(this::deployVerticle)
                .collect(Collectors.toList());

        Single.merge(deploys)
                .subscribe();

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
                        .filter(DeployConfigUtil::appConfigCheckNull)
                        .map(DeployConfigUtil::createModuleContexts)
                        .flatMap(Collection::stream)
                        .collect(Collectors.toList());

        if (moduleContextList.isEmpty()) {
            kernelLogger.warn("empty list for module to deploy, something wrong?");
        }
        return moduleContextList;
    }


    private void storeDeploymentId(String artifact, Pair<String, String> deploymentIdAndIsoGroup) {
        kernelLogger.info(String.format("Deployment ID [%s], Iso Group [%s]",
                deploymentIdAndIsoGroup.getLeft(), deploymentIdAndIsoGroup.getRight()));
        deploymentIds.put(artifact, deploymentIdAndIsoGroup);
    }

    private void processDeploymentResult(String artifact, Pair<String, String> result) {
        kernelLogger.info("Deployment succeeded for " + artifact);
        storeDeploymentId(artifact, result);
    }

    private Single<Pair<String, String>> invokeDeploy(ModuleContext moduleContext, String artifact) {
        final String isoGroup = UUID.randomUUID().toString();
        kernelLogger.info(format("Starting deployment [%s]", artifact));

        return Try.of(DeploymentData::new)
                .map((dd) -> dd.setModuleContext(moduleContext))
                .map((dd) -> dd.setArtifactLocation(currentDir + "/" + artifact))
                .map((dd) -> dd.setArtifact(new File(dd.artifactLocation())))
                .toMaybe()
                .flatMap(dd -> expandJarToTmpDir(vertx, dd, moduleContext.getModuleType()))
                .flatMap(TLKernelVerticle::createTemplateVerticle)
                .map((dd) -> createDeploymentOptions(isoGroup, dd))
                .flatMapSingle(this::vertxDeployVerticle)
                .map(res -> Pair.of(res, isoGroup))
                .doOnSuccess(res -> kernelLogger.info("Done"))
                .doOnError(e -> kernelLogger.error("Error in deploying verticle", e));
    }

    private DeploymentData createDeploymentOptions(String isoGroup, DeploymentData deploymentData) {
        Path paths = deploymentData.expandArtifactToTempDirectory();
        JsonObject jsonDepOptions = new JsonObject();
        jsonDepOptions.put("isolationGroup", isoGroup);
        jsonDepOptions.put("extraClasspath", Collections.singletonList(paths.toString()));
        var depOptions =  new DeploymentOptions(jsonDepOptions)
                .setConfig(createDeploymentOptionsConfig(deploymentData));
        return deploymentData.setDeploymentOptions(depOptions);
    }

    private JsonObject createDeploymentOptionsConfig(DeploymentData deploymentData) {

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
                .put("provider", moduleContext.getProvider())
                .put("buildName", moduleContext.getBuildName())
                .put("appName", moduleContext.getAppName())
                .put("applicationId", moduleContext.getApplicationId())
                .put("manifestIds", moduleContext.getManifestIds())
                .put("appversionIds", moduleContext.getAppversionIds())
                .put("aws", moduleContext.getAws())
                .put("moduleConfigMap", moduleConfigMap);

        kernelLogger.info("Config to deploy module is: " + config.toString());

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

    private Single<Pair<String, String>> deployVerticle(ModuleContext moduleContext) {
        var artifact = getArtifactName(moduleContext);
        return downloadArtifactFromBucket(artifact, moduleContext)
                .flatMap(pathToArtifact -> invokeDeploy(moduleContext, pathToArtifact))
                .doOnSuccess(res -> processDeploymentResult(artifact, res))
                .doOnError(e -> kernelLogger.error("Error in deploying verticle", e));
    }

    private GetObjectRequest.Builder downloadJarReq(String name, GetObjectRequest.Builder gor,
                                                    ModuleContext moduleContext) {
        if (StringUtils.equalsIgnoreCase(moduleContext.getModuleType(), JS_MODULE)) {
            var jsArtifactBucket = Try.ofNullable(moduleContext.getConfigMap().get(JS_ARTIFACT_BUCKET))
                    .map(Object::toString)
                    .orElse(DEFAULT_JS_BUCKET);
            return gor.key(name).bucket(jsArtifactBucket);
        }
        return gor.key(name).bucket(bucket_name);
    }

    /**
     * <p>This method download jar from a given bucket.
     * </p>
     *
     * @param artifact download jar from bucket
     * @param moduleContext ModuleContext
     * @return Returns completable object
     * @since 1.0
     */
    private Single<String> downloadArtifactFromBucket(String artifact, ModuleContext moduleContext) {
        kernelLogger.info("Downloading {} artifact [{}]", moduleContext.getModuleType(), artifact);

        var cred = DefaultCredentialsProvider.builder()
                .build();

        final S3AsyncClient s3 = S3AsyncClient.builder()
                .credentialsProvider(cred).region(Region.US_EAST_1).build();

        File outputFile = new File(currentDir + "/" + artifact);

        if (outputFile.exists()) {
            kernelLogger.info("File exists");
            return Single.just(artifact);
        } else {
            outputFile.getParentFile().mkdirs();
            return vertx.rxExecuteBlocking(promise -> getFile(promise, moduleContext, s3, artifact, outputFile))
                    .doOnSuccess(item -> kernelLogger.info("Downloaded Jar file " + artifact))
                    .doOnError(e -> kernelLogger.error("Failed to download Jar file " + artifact))
                    .map(item -> artifact)
                    .toSingle();
        }

    }

    private void getFile(Promise<Object> promise, ModuleContext moduleContext,
                         S3AsyncClient s3, String jarName, File outputFile) {
        Maybe.fromFuture(s3.getObject(builder -> downloadJarReq(jarName, builder, moduleContext),
                AsyncResponseTransformer.toFile(outputFile))
                .toCompletableFuture())
                .subscribe(promise::complete, promise::fail);
    }

    private Single<String> vertxDeployVerticle(DeploymentData dd) {
        return vertx.rxDeployVerticle(dd.javaDeploymentName(), dd.deploymentOptions())
                .doOnError(err -> baseLogger.error("Error While Deploying Verticle: ", err))
                .retryWhen((Flowable<Throwable> flowable) -> flowable.take(3).delay(2000, TimeUnit.MILLISECONDS));
    }

    private String getArtifactName(ModuleContext moduleContext) {
        return StringUtils.equals(moduleContext.getModuleType(), JS_MODULE) 
                ? moduleContext.getJsFile() 
                : moduleContext.getJar();
    }

    static class DeploymentData {

        private DeploymentOptions deploymentOptions;
        private File artifact;
        private Path expandArtifactToTempDirectory;
        private String templateVerticle;
        private String artifactLocation;
        private ModuleContext moduleContext;

        public ModuleContext moduleContext() {
            return moduleContext;
        }

        public DeploymentData setModuleContext(ModuleContext moduleContext) {
            this.moduleContext = moduleContext;
            return this;
        }


        public DeploymentData setDeploymentOptions(DeploymentOptions deploymentOptions) {
            this.deploymentOptions = deploymentOptions;
            return this;
        }

        public DeploymentOptions deploymentOptions() {
            return deploymentOptions;
        }

        public DeploymentData setArtifact(File artifact) {
            this.artifact = artifact;
            return this;
        }

        public String jarPath() {
            return artifact.getPath();
        }

        public DeploymentData setExpandedPath(Path expandArtifactToTempDirectory) {
            this.expandArtifactToTempDirectory = expandArtifactToTempDirectory;
            return this;
        }

        public Path expandArtifactToTempDirectory() {
            return expandArtifactToTempDirectory;
        }

        public DeploymentData setTemplateVerticle(String templateVerticle) {
            this.templateVerticle = templateVerticle;
            return this;
        }

        public String templateVerticle() {
            return templateVerticle;
        }

        public DeploymentData setArtifactLocation(String artifactLocation) {
            this.artifactLocation = artifactLocation;
            return this;
        }

        public String artifactLocation() {
            return artifactLocation;
        }

        public String javaDeploymentName() {
            return "java:" + templateVerticle();
        }
    }
}
