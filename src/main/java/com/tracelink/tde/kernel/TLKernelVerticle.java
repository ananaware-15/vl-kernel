package com.tracelink.tde.kernel;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.api.functional.Try;
import com.tracelink.tde.sdk.TLBaseVerticle;
import com.tracelink.tde.sdk.config.TLConfigRetriever;
import com.tracelink.tde.sdk.context.DefaultContext;
import com.tracelink.tde.sdk.event.client.TLEventClient;
import com.tracelink.tde.sdk.utils.ResourceUtils;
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
import java.nio.file.Path;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.stream.Collectors;

import static java.lang.String.format;
import static org.apache.commons.lang3.StringUtils.split;

public class TLKernelVerticle extends TLBaseVerticle {

    private static String bucket_name = "silver-dsnp";
    private final String currentDir = System.getProperty("user.dir");
    private final Map<String, Pair<String, String>> deploymentIds = Maps.newHashMap();
    private static Logger logger = LoggerFactory.getLogger(TLKernelVerticle.class);
    final ConfigChange configChangeItem = new ConfigChange();
    private Router router;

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
            TLEventClient tlEventClient = new TLEventClient(vertx);
            TLObjectMessage tlmessage = new TLObjectMessage();
            tlmessage.setMessage(message.orElse("Tracelink"));
            var result = Try.of(() -> {
                        EventSupport eventSupport = new EventSupport();
                        Context context = new DefaultContext(eventSupport.createHeaders(eventName));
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

        List<String> jarList = Optional.ofNullable(configChange)
                .map(ConfigChange::getNewConfiguration)
                .map(o -> o.getString("jarlist"))
                .map(str -> Lists.newArrayList(split(str, ",")))
                .orElse(Lists.newArrayList());

        List<String> undeployList = deploymentIds.keySet().stream()
                .filter(depKey -> !jarList.contains(depKey))
                .collect(Collectors.toList());

        List<String> deployList = jarList.stream()
                .filter(name -> !deploymentIds.containsKey(name))
                .collect(Collectors.toList());

        undeployList.stream()
                .map(deploymentIds::get)
                .filter(Objects::nonNull)
                .forEach(id -> vertx.undeploy(id.getLeft()));
        undeployList.stream()
                .forEach(deploymentIds::remove);

        Single.merge(deployList.stream()
                .map(jar -> deployVerticle(jar, configChange.getNewConfiguration()))
                .collect(Collectors.toList()))
                .subscribe();
    }

    private void processConfig(JsonObject obj) {
        configChangeItem.setNewConfiguration(obj);
        var deploys = Optional.ofNullable(obj)
                .map(o -> o.getString("jarlist"))
                .map(str -> Lists.newArrayList(split(str, ",")))
                .stream()
                .flatMap(Collection::stream)
                .map(jar -> deployVerticle(jar, obj))
                .collect(Collectors.toList());

        Single.merge(deploys)
                .subscribe();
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

    private Single<Pair<String, String>> invokeDeploy(String jarName) {
        final String isoGroup = UUID.randomUUID().toString();
        logger.info(format("Starting deployment [%s]", jarName));

        return Try.of(DeploymentData::new)
                .map((dd) -> dd.setJarLocation(currentDir + "/" + jarName))
                .map((dd) -> dd.setJarFile(new File(dd.jarLocation())))
                .map(TLKernelVerticle::setExpandPath)
                .map((dd) -> dd.setTemplateVerticle(
                        ResourceUtils.createTemplateVerticle(dd.expandJarToTempDirectory().get())))
                .map((dd) -> dd.setDeploymentOptions(
                        createDeploymentOptions(isoGroup, dd.jarLocation(), dd.expandJarToTempDirectory())))
                .map(this::vertxDeployVerticle)
                .getOrElseGet(Single::error)
                .map(res -> Pair.of(res, isoGroup))
                .doOnSuccess(res -> logger.info("Done"))
                .doOnError(e -> logger.error("Error in deploying verticle", e));
    }

    private DeploymentOptions createDeploymentOptions(String isoGroup, String jarLocation, Try<Path> paths) {
        return new DeploymentOptions()
                .setIsolationGroup(isoGroup)
                .setExtraClasspath(Collections.singletonList(paths.get().toString()))
                .setConfig(createDeploymentOptionsConfig(jarLocation, paths));
    }

    private JsonObject createDeploymentOptionsConfig(String jarLocation, Try<Path> paths) {

        JsonObject jsonObject = configChangeItem.getNewConfiguration();
        logger.info("**** config = " + jsonObject.toString());

        return new JsonObject()
                .put("jar", jarLocation)
                .put("deployedAt", paths.get().toString())
                .put("deploymentName", jsonObject.getValue("deploymentName"))
                .put("moduleList", jsonObject.getValue("moduleList"))
                .put("provider", jsonObject.getValue("provider"))
                .put("buildNumber", jsonObject.getValue("buildNumber"))
                .put("appName", jsonObject.getValue("appName"));
    }

    private Single<Pair<String, String>> deployVerticle(String jarName, JsonObject obj) {

        return downloadJarFromBucket(jarName)
                .flatMap(this::invokeDeploy)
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
