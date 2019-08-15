package com.tracelink.tde.kernel;

import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.kernel.cofigs.ApplicationConfig;
import com.tracelink.tde.kernel.cofigs.AppsConfig;
import com.tracelink.tde.kernel.cofigs.DeployConfigUtil;
import com.tracelink.tde.kernel.cofigs.DeploymentConfig;
import com.tracelink.tde.kernel.cofigs.ModuleConfig;
import com.tracelink.tde.sdk.TLBaseVerticle;
import com.tracelink.tde.sdk.config.TLConfigRetriever;
import com.tracelink.tde.sdk.context.DefaultContext;
import com.tracelink.tde.sdk.context.ModuleContext;
import com.tracelink.tde.sdk.context.SchemasRepo;
import com.tracelink.tde.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.tde.sdk.event.client.TLEventClient;
import com.tracelink.tde.sdk.prefixlookup.PrefixLookupRegistry;
import com.tracelink.tde.sdk.utils.Yaml;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.circuitbreaker.CircuitBreakerOptions;
import io.vertx.config.ConfigChange;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.json.JsonObject;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.circuitbreaker.CircuitBreaker;
import io.vertx.reactivex.core.Future;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.http.HttpServer;
import io.vertx.reactivex.ext.dropwizard.MetricsService;
import io.vertx.reactivex.ext.healthchecks.HealthCheckHandler;
import io.vertx.reactivex.ext.healthchecks.HealthChecks;
import io.vertx.reactivex.ext.web.Router;
import io.vertx.reactivex.ext.web.RoutingContext;
import org.apache.commons.lang3.tuple.Pair;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.profiles.ProfileFile;
import software.amazon.awssdk.profiles.ProfileFile.Type;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;

import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Collectors;

import static java.lang.String.format;

public class TLKernelVerticle extends TLBaseVerticle {

    private static String bucket_name = "";
    private final String currentDir = System.getProperty("user.dir");
    private final Map<String, Pair<String, String>> deploymentIds = Maps.newHashMap();
    private static DeploymentConfig deploymentConfig;
    private static Logger logger = LoggerFactory.getLogger(TLKernelVerticle.class);
    final ConfigChange configChangeItem = new ConfigChange();
    private Router router;
    private SchemasRepo schemasRepo;
    /**
     * We extract schemas for objects which will be saved into worldview.
     * There are 2 paths required:
     * 1. schemas/types
     * 2. schemas/relationships
     */
    public static final String SCHEMAS_DIR_TYPES = "schemas/types";
    public static final String SCHEMAS_DIR_RELATIONSHIPS = "schemas/relationships/";
    public static final String[] SCHEMA_DIRS = new String[]{SCHEMAS_DIR_TYPES, SCHEMAS_DIR_RELATIONSHIPS};

    private static DeploymentData setExpandPath(DeploymentData dd) {
        return dd.setExpandedPath(ResourceUtils.expandJarToTempDirectory(dd.jarPath()));
    }

    protected String getVerticleName() {
        return getClass().getSimpleName();
    }

    @Override
    public Maybe<Object> rxUnRegisterConsumers() {
        return null;
    }

    @Override
    protected void onStartup() {

        TLConfigRetriever tlConfigRetriever = new TLConfigRetriever(vertx);
        tlConfigRetriever.initialize(this::onConfigChange);
        tlConfigRetriever.rxGetConfig()
                .doOnSuccess(x -> logger.info(format("Config retrieved: %s", x.encodePrettily())))
                .doOnSuccess(this::processConfig)
                .doOnError(e -> logger.error("Failed to retrieve config", e))
                .subscribe();

        // Initialize the Schema cache Repository
        schemasRepo = SchemasRepo.getInstance();
        // Initialize WV clients cache
        WorldviewClientsCache.getInstance().init(vertx);

        // TODO On change listener
        // tlConfigRetriever.registerListener();

        router = Router.router(vertx);

        // TODO Needs to be revisted, this is a simple health check to start
        HealthCheckHandler healthCheckHandler = HealthCheckHandler.createWithHealthChecks(HealthChecks.create(vertx));
        router.get("/health").handler(healthCheckHandler);

        // TODO Also needs revisting to consolidate metrics
        router.get("/metrics").handler(this::getMetrics);

        router.get("/applications").handler(this::getApplications);

        router.get("/events").handler(this::sendEvent);

        router.get("/reload").handler(this::sendReload);

        HttpServer server = vertx.createHttpServer();
        server.requestHandler(router)
                .rxListen(Integer.valueOf(System.getProperty("port", "9000")))
                .subscribe(x -> {
                    logger.info("Hello! " + x.toString());
                });
    }

    @Override
    protected Maybe<Object> onStop() throws Exception {
        return null;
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
            TLEventClient tlEventClient = new TLEventClient(vertx, PrefixLookupRegistry.getPrefixLookupManager());
            TLObjectMessage tlmessage = new TLObjectMessage();
            tlmessage.setMessage(message.orElse("Tracelink"));
            var result = Try.of(() -> {
                        EventSupport eventSupport = new EventSupport();
                        Context context = DefaultContext.builder()
                                .withEventHeaders(eventSupport.createHeaders(eventName))
                                .build();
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
    public void registerConsumers(Future<Object> future) {
        future.complete();
    }

    private void onConfigChange(ConfigChange configChange) {
        configChangeItem.setPreviousConfiguration(configChange.getPreviousConfiguration());
        configChangeItem.setNewConfiguration(configChange.getNewConfiguration());

        getKernelConfig(configChange.getNewConfiguration());

        List<ModuleContext> moduleContextList = Optional.ofNullable(configChange)
                .map(ConfigChange::getNewConfiguration)
                .map(this::getModuleContextList)
                .orElse(Lists.newArrayList());

        List<String> jarList = moduleContextList
                .stream()
                .map(moduleContext -> moduleContext.getJar())
                .collect(Collectors.toList());

        List<String> undeployList = deploymentIds.keySet().stream()
                .filter(depKey -> !jarList.contains(depKey))
                .collect(Collectors.toList());

        Set<String> deployJarList = jarList.stream()
                .filter(name -> !deploymentIds.containsKey(name))
                .collect(Collectors.toSet());

        List<ModuleContext> deployList = moduleContextList
                .stream()
                .filter(moduleContext -> deployJarList.contains(moduleContext.getJar()))
                .collect(Collectors.toList());

        undeployList.stream()
                .map(deploymentIds::get)
                .filter(Objects::nonNull)
                .forEach(id -> vertx.undeploy(id.getLeft()));
        undeployList.stream()
                .forEach(deploymentIds::remove);

        Single.merge(deployList.stream()
                .map(moduleContext -> deployVerticle(moduleContext))
                .collect(Collectors.toList()))
                .subscribe();
    }

    private void processConfig(JsonObject obj) {
        configChangeItem.setNewConfiguration(obj);

        getKernelConfig(obj);

        var deploys = getModuleContextList(obj)
                .stream()
                .map(moduleContext -> deployVerticle(moduleContext))
                .collect(Collectors.toList());

        Single.merge(deploys)
                .subscribe();

    }

    private void getKernelConfig(JsonObject obj) {
        bucket_name = Try.ofNullable(obj)
                .map(config -> config.getString("jarS3BucketName"))
                .getOrElseGet(e -> {
                    logger.error("fail to get config for jarS3BucketName", e);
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
            logger.warn("empty list for module to deploy, something wrong?");
        }
        return moduleContextList;
    }


    private void storeDeploymentId(String jarName, Pair<String, String> deploymentIdAndIsoGroup) {
        logger.info(String.format("Deployment ID [%s], Iso Group [%s]",
                deploymentIdAndIsoGroup.getLeft(), deploymentIdAndIsoGroup.getRight()));
        deploymentIds.put(jarName, deploymentIdAndIsoGroup);
    }

    private void processDeploymentResult(String jarName, Pair<String, String> result) {
        logger.info("Deployment succeeded");
        storeDeploymentId(jarName, result);
    }

    private Single<Pair<String, String>> invokeDeploy(ModuleContext moduleContext) {
        final String isoGroup = UUID.randomUUID().toString();
        String jarName = moduleContext.getJar();
        logger.info(format("Starting deployment [%s]", jarName));

        return Try.of(DeploymentData::new)
                .map((dd) -> dd.setModuleContext(moduleContext))
                .map((dd) -> dd.setJarLocation(currentDir + "/" + jarName))
                .map((dd) -> dd.setJarFile(new File(dd.jarLocation())))
                .map(TLKernelVerticle::setExpandPath)
                .map((dd) -> dd.setTemplateVerticle(
                        ResourceUtils.createTemplateVerticle(dd.expandJarToTempDirectory().get())))
                .flatMap(this::loadSchemasToCacheRepo)
                .map((dd) -> dd.setDeploymentOptions(
                        createDeploymentOptions(isoGroup, dd)))
                .map(this::vertxDeployVerticle)
                .getOrElseGet(Single::error)
                .map(res -> Pair.of(res, isoGroup))
                .doOnSuccess(res -> logger.info("Done"))
                .doOnError(e -> logger.error("Error in deploying verticle", e));
    }

    private DeploymentOptions createDeploymentOptions(String isoGroup, DeploymentData deploymentData) {
        Try<Path> paths = deploymentData.expandJarToTempDirectory();
        return new DeploymentOptions()
                .setIsolationGroup(isoGroup)
                .setExtraClasspath(Collections.singletonList(paths.get().toString()))
                .setConfig(createDeploymentOptionsConfig(deploymentData));
    }

    private Try<DeploymentData> loadSchemasToCacheRepo(DeploymentData deploymentData) {

        String appName = deploymentData.moduleContext.getAppName();
        String moduleName = deploymentData.moduleContext.getModuleName();

        loadSchemasLogs(appName, moduleName);

        return deploymentData
                .expandJarToTempDirectory()
                .flatMap(path -> {
                    logger.debug("app is:" + appName);
                    for (String schemasDir : SCHEMA_DIRS) {
                        Path schemaResolvePath = path.resolve(schemasDir);
                        logger.info("schema path is: " + schemaResolvePath);
                        if (!Files.exists(schemaResolvePath)) {
                            // no file exist, this is possible when jar file doesn't have schemas
                            // for example application only have types but doesn't have relations
                            // so just log as info and continue
                            logger.info(format("%s does't not exist, no schemas for this?", schemaResolvePath));
                            continue;
                        }
                        Try<Void> appendSchemasTry =
                                schemasRepo.appendSchemasForAppFromDirPath(appName, schemaResolvePath);
                        if (appendSchemasTry.isFailure()) {
                            String errMsg =
                                    String.format("fail to load schemas, app is %s, module is %s", appName, moduleName);
                            logger.error(errMsg, appendSchemasTry.getCause());
                            return Try.failure(appendSchemasTry.getCause());
                        }
                    }
                    return Try.success("Success in schemas loading");
                })
                // link load schemas to deployment, if fail(failures other than just no schema exist)
                // then don't go head to deploy Verticle
                .map(msg -> deploymentData);
    }

    /**
     * @param appName appName
     * @param moduleName moduleName
     */
    private void loadSchemasLogs(String appName, String moduleName) {

        Set<String> schemasForApp = schemasRepo.getSchemasForApp(appName);

        logger.info(String.format("%s schemas loaded for app:%s from module:%s",
                schemasForApp.size(),
                appName,
                moduleName));

        logger.info("The schemas are listed below:");
        for (String schema : schemasForApp) {
            logger.info(schema);
        }
        logger.info("Done listing all schemas");
    }

    private JsonObject createDeploymentOptionsConfig(DeploymentData deploymentData) {

        String jarLocation = deploymentData.jarLocation();
        Try<Path> paths = deploymentData.expandJarToTempDirectory();
        ModuleContext moduleContext = deploymentData.moduleContext();

        Map<String, Object> moduleConfigMap = new HashMap<>();

        Optional.ofNullable(moduleContext.getConfigs())
                .orElseGet(Collections::emptyList)
                .stream()
                .filter(moduleVerticleConfig ->
                        !Strings.isNullOrEmpty(moduleVerticleConfig.getName())
                                && !Strings.isNullOrEmpty(moduleVerticleConfig.getValue())
                )
                .forEach(moduleVerticleConfig ->
                        moduleConfigMap.put(moduleVerticleConfig.getName(), moduleVerticleConfig.getValue()));

        JsonObject config = new JsonObject()
                .put("jar", jarLocation)
                .put("deployedAt", paths.get().toString())
                .put("deploymentName", deploymentConfig.getDeploymentName())
                .put("deploymentTag", deploymentConfig.getDeploymentTag())
                .put("moduleName", moduleContext.getModuleName())
                .put("provider", moduleContext.getProvider())
                .put("buildName", moduleContext.getBuildName())
                .put("appName", moduleContext.getAppName())
                .put("aws", moduleContext.getAws())
                .put("moduleConfigMap", moduleConfigMap);

        logger.info("Config to deploy module is: " + config.toString());

        return config;
    }

    private Single<Pair<String, String>> deployVerticle(ModuleContext moduleContext) {

        String jarName = moduleContext.getJar();
        return downloadJarFromBucket(jarName)
                .flatMap(jarSingle -> invokeDeploy(moduleContext))
                .doOnSuccess(res -> processDeploymentResult(jarName, res))
                .doOnError(e -> logger.error("Error in deploying verticle", e));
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

        logger.info(format("Downloading jarfile [%s]", jarName));

        var cred = DefaultCredentialsProvider.builder()
                .build();

        final S3AsyncClient s3 = S3AsyncClient.builder()
                .credentialsProvider(cred).region(Region.US_EAST_1).build();

        File outputFile = new File(currentDir + "/" + jarName);

        if (outputFile.exists()) {
            logger.info("File exists");
            return Single.just(jarName);
        } else {
            outputFile.getParentFile().mkdirs();
            return vertx.rxExecuteBlocking(future -> getFile(future, s3, jarName, outputFile))
                    .doOnSuccess(item -> logger.info("Jar downloaded"))
                    .doOnError(e -> logger.error("Bad things"))
                    .map(item -> jarName)
                    .toSingle();
        }

    }

    private void getFile(Future<Object> future, S3AsyncClient s3, String jarName, File outputFile) {
        Maybe.fromFuture(s3.getObject(builder -> downloadJarReq(jarName, builder),
                AsyncResponseTransformer.toFile(outputFile))
                .toCompletableFuture())
                .subscribe(future::complete, future::fail);
    }

    /**
     * <p>This method sget metrics from event bus
     * </p>
     *
     * @param context Routing context
     * @since 1.0
     */
    private void getMetrics(RoutingContext context) {
        JsonObject service = null;
        MetricsService metricsService = null;
        metricsService = MetricsService.create(vertx);
        service = metricsService.getMetricsSnapshot(vertx);
        context.response().end(service.encodePrettily());
    }

    private Single<String> vertxDeployVerticle(DeploymentData dd) {
        return vertx.rxDeployVerticle(dd.javaDeploymentName(), dd.deploymentOptions());
    }


    class DeploymentData {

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
