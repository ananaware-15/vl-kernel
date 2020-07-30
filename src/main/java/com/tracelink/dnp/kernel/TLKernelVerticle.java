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
import io.vertx.reactivex.core.http.HttpServer;
import io.vertx.reactivex.ext.healthchecks.HealthCheckHandler;
import io.vertx.reactivex.ext.healthchecks.HealthChecks;
import io.vertx.reactivex.ext.web.Router;
import io.vertx.reactivex.ext.web.RoutingContext;
import io.vertx.reactivex.micrometer.PrometheusScrapingHandler;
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
import java.util.stream.Collectors;

import static java.lang.String.format;

public class TLKernelVerticle extends TLBaseVerticle {

    private static String bucket_name = "";
    private final String currentDir = System.getProperty("user.dir");
    private final Map<String, Pair<String, String>> deploymentIds = Maps.newHashMap();
    private static DeploymentConfig deploymentConfig;
    private ContextLogger kernelLogger;
    final ConfigChange configChangeItem = new ConfigChange();
    private Router router;
    private PublishSubject<ConfigChange> configChangePublisher;

    private static DeploymentData setExpandPath(DeploymentData dd) {
        return dd.setExpandedPath(ResourceUtils.expandJarToTempDirectory(dd.jarPath()));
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
    public void registerConsumers() {
        if (kernelLogger == null) {
            kernelLogger = Utils.createLogger("default", "kernelLogger", "prometheus",
                    TLKernelVerticle.class, baseLogger.getLicensePlate(), moduleContext);
        }
    }

    private void setupConfigChange() {
        configChangePublisher = PublishSubject.create();
        configChangePublisher.concatMapSingle(this::handleConfigChange).subscribe();
    }

    protected void onConfigChange(ConfigChange configChange) {
        configChangePublisher.onNext(configChange);
    }

    protected Single<List<String>> handleConfigChange(ConfigChange configChange) {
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

        List<String> jarList = moduleContextList
                .stream()
                .map(ModuleContext::getJar)
                .collect(Collectors.toList());

        List<String> undeployList = deploymentIds.keySet().stream()
                .filter(depKey -> !jarList.contains(depKey))
                .collect(Collectors.toList());

        kernelLogger.info("Map Size: {}", deploymentIds.size());
        kernelLogger.info("Map key set: {}", deploymentIds.keySet());
        kernelLogger.info("Map Values: {}", deploymentIds.values());

        Set<String> deployJarList = jarList.stream()
                .peek(jar -> {
                    kernelLogger.info("Jar i got from list: {}", jar);
                    kernelLogger.info("does deploymentIds: {} conatins this jar: {} ? {}", deploymentIds.keySet(),
                            jar, !deploymentIds.containsKey(jar));
                })
                .filter(name -> !deploymentIds.containsKey(name))
                .collect(Collectors.toSet());

        kernelLogger.info("Deploy Jar List Size: {}", deployJarList);

        List<ModuleContext> deployList = moduleContextList
                .stream()
                .filter(moduleContext -> deployJarList.contains(moduleContext.getJar()))
                .collect(Collectors.toList());

        var undeployWork = Observable.fromIterable(undeployList)
                .map(deploymentIds::get)
                .map(Pair::getLeft)
                .flatMapSingle(id -> vertx.rxUndeploy(id).toSingle(() -> id)
                        .doOnSuccess(ids -> {
                            kernelLogger.info("Successfully Undeployed Verticle : {}", ids);
                            kernelLogger.info("Before Removing Map Size: {}", deploymentIds.size());
                            kernelLogger.info("Before Removing  Map key set: {}", deploymentIds.keySet());
                            kernelLogger.info("Before Removing  Map Values: {}", deploymentIds.values());
                            deploymentIds.remove(ids);
                            kernelLogger.info("After Removing Map Size: {}", deploymentIds.size());
                            kernelLogger.info("After Removing  Map key set: {}", deploymentIds.keySet());
                            kernelLogger.info("After Removing  Map Values: {}", deploymentIds.values());
                        }))
                .toList()
                .doOnSuccess(succ -> kernelLogger.info("Undeployed all verticles from the list: size: {}",
                        succ.size()))
                .doOnError(err -> kernelLogger.error("Error while undeploying verticle:", err));

        kernelLogger.info("Size of the deployList:{}", deployList.size());

        var deployWork = Observable.fromIterable(deployList)
                .flatMapSingle(this::deployVerticle)
                .map(Pair::getLeft)
                .toList()
                .doOnSuccess(succ -> kernelLogger.info("Deployed all verticles from the list: size: {}",
                        succ.size()))
                .doOnError(err -> kernelLogger.error("Error while deploying verticle:", err));

        if (undeployList.isEmpty()) {
            return deployWork
                    .doOnSuccess(ign ->
                            kernelLogger.info("Nothing to undeploy Starting to deploy verticles in thelist: {}",
                                    deployList.size()))
                    .doOnSuccess(id -> kernelLogger.info("onConfigChange : Finished applying config changes"));
        } else if (deployList.isEmpty()) {
            return undeployWork
                    .doOnSuccess(ign ->
                            kernelLogger.info("undeployed all verticles in the list"))
                    .doOnSuccess(ign -> kernelLogger.info("onConfigChange : Finished applying config changes"));
        } else {
            kernelLogger.info("Nothing to deploy or undeploy");
            return deployWork;
        }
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


    private void storeDeploymentId(String jarName, Pair<String, String> deploymentIdAndIsoGroup) {
        kernelLogger.info(String.format("Deployment ID [%s], Iso Group [%s]",
                deploymentIdAndIsoGroup.getLeft(), deploymentIdAndIsoGroup.getRight()));
        deploymentIds.put(jarName, deploymentIdAndIsoGroup);
    }

    private void processDeploymentResult(String jarName, Pair<String, String> result) {
        kernelLogger.info("Deployment succeeded for " + jarName);
        storeDeploymentId(jarName, result);
    }

    private Single<Pair<String, String>> invokeDeploy(ModuleContext moduleContext) {
        final String isoGroup = UUID.randomUUID().toString();
        String jarName = moduleContext.getJar();
        kernelLogger.info(format("Starting deployment [%s]", jarName));

        return Try.of(DeploymentData::new)
                .map((dd) -> dd.setModuleContext(moduleContext))
                .map((dd) -> dd.setJarLocation(currentDir + "/" + jarName))
                .map((dd) -> dd.setJarFile(new File(dd.jarLocation())))
                .map(TLKernelVerticle::setExpandPath)
                .map((dd) -> dd.setTemplateVerticle(
                        ResourceUtils.createTemplateVerticle(dd.expandJarToTempDirectory().get())))
                .map((dd) -> dd.setDeploymentOptions(
                        createDeploymentOptions(isoGroup, dd)))
                .map(this::vertxDeployVerticle)
                .getOrElseGet(Single::error)
                .map(res -> Pair.of(res, isoGroup))
                .doOnSuccess(res -> kernelLogger.info("Done"))
                .doOnError(e -> kernelLogger.error("Error in deploying verticle", e));
    }

    private DeploymentOptions createDeploymentOptions(String isoGroup, DeploymentData deploymentData) {
        Try<Path> paths = deploymentData.expandJarToTempDirectory();
        JsonObject depOptions = new JsonObject();
        depOptions.put("isolationGroup", isoGroup);
        depOptions.put("extraClasspath", Collections.singletonList(paths.get().toString()));
        return new DeploymentOptions(depOptions)
                .setConfig(createDeploymentOptionsConfig(deploymentData));
    }

    private JsonObject createDeploymentOptionsConfig(DeploymentData deploymentData) {

        String jarLocation = deploymentData.jarLocation();
        Try<Path> paths = deploymentData.expandJarToTempDirectory();
        ModuleContext moduleContext = deploymentData.moduleContext();
        Map<String, Object> moduleConfigMap = getModuleConfigMap(moduleContext);

        JsonObject config = new JsonObject()
                .put("jar", jarLocation)
                .put("deployedAt", paths.get().toString())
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

        String jarName = moduleContext.getJar();
        return downloadJarFromBucket(jarName)
                .flatMap(jarSingle -> invokeDeploy(moduleContext))
                .doOnSuccess(res -> processDeploymentResult(jarName, res))
                .doOnError(e -> kernelLogger.error("Error in deploying verticle", e));
    }

    private GetObjectRequest.Builder downloadJarReq(String name, GetObjectRequest.Builder gor) {
        return gor.key(name).bucket(bucket_name);
    }


    /**
     * <p>This method download jar from a given bucket.
     * </p>
     *
     * @param jarName download jar from bucket
     * @return Returns completable object
     * @since 1.0
     */
    private Single<String> downloadJarFromBucket(String jarName) {

        kernelLogger.info(format("Downloading jarfile [%s]", jarName));

        var cred = DefaultCredentialsProvider.builder()
                .build();

        final S3AsyncClient s3 = S3AsyncClient.builder()
                .credentialsProvider(cred).region(Region.US_EAST_1).build();

        File outputFile = new File(currentDir + "/" + jarName);

        if (outputFile.exists()) {
            kernelLogger.info("File exists");
            return Single.just(jarName);
        } else {
            outputFile.getParentFile().mkdirs();
            return vertx.rxExecuteBlocking(promise -> getFile(promise, s3, jarName, outputFile))
                    .doOnSuccess(item -> kernelLogger.info("Downloaded Jar file " + jarName))
                    .doOnError(e -> kernelLogger.error("Failed to download Jar file " + jarName))
                    .map(item -> jarName)
                    .toSingle();
        }

    }

    private void getFile(Promise<Object> promise, S3AsyncClient s3, String jarName, File outputFile) {
        Maybe.fromFuture(s3.getObject(builder -> downloadJarReq(jarName, builder),
                AsyncResponseTransformer.toFile(outputFile))
                .toCompletableFuture())
                .subscribe(promise::complete, promise::fail);
    }

    private Single<String> vertxDeployVerticle(DeploymentData dd) {
        return vertx.rxDeployVerticle(dd.javaDeploymentName(), dd.deploymentOptions())
                .doOnError(err -> baseLogger.error("Error While Deploying Verticle: ", err))
                .retryWhen((Flowable<Throwable> flowable) -> flowable.take(3).delay(2000, TimeUnit.MILLISECONDS));
    }

    static class DeploymentData {

        private DeploymentOptions deploymentOptions;
        private File jarFile;
        private Try<Path> expandJarToTempDirectory;
        private Try<String> templateVerticle;
        private String jarLocation;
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

        public DeploymentData setJarFile(File jarFile) {
            this.jarFile = jarFile;
            return this;
        }

        public String jarPath() {
            return jarFile.getPath();
        }

        public DeploymentData setExpandedPath(Try<Path> expandJarToTempDirectory) {
            this.expandJarToTempDirectory = expandJarToTempDirectory;
            return this;
        }

        public Try<Path> expandJarToTempDirectory() {
            return expandJarToTempDirectory;
        }

        public DeploymentData setTemplateVerticle(Try<String> templateVerticle) {
            this.templateVerticle = templateVerticle;
            return this;
        }

        public Try<String> templateVerticle() {
            return templateVerticle;
        }

        public DeploymentData setJarLocation(String jarLocation) {
            this.jarLocation = jarLocation;
            return this;
        }

        public String jarLocation() {
            return jarLocation;
        }

        public String javaDeploymentName() {
            return "java:" + templateVerticle().get();
        }
    }
}
