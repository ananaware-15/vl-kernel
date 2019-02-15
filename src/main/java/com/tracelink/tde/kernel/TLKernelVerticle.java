package com.tracelink.tde.kernel;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.tde.sdk.TLBaseVerticle;
import com.tracelink.tde.sdk.config.TLConfigRetriever;
import com.tracelink.tde.sdk.utils.VertxCompletableFuture;
import io.reactivex.Single;
import io.vertx.config.ConfigChange;
import io.vertx.config.ConfigRetrieverOptions;
import io.vertx.config.ConfigStoreOptions;
import io.vertx.core.AsyncResult;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.json.Json;
import io.vertx.core.json.JsonObject;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.config.ConfigRetriever;
import io.vertx.reactivex.ext.dropwizard.MetricsService;
import io.vertx.reactivex.ext.healthchecks.HealthCheckHandler;
import io.vertx.reactivex.ext.healthchecks.HealthChecks;
import io.vertx.reactivex.ext.web.Router;
import io.vertx.reactivex.ext.web.RoutingContext;
import org.apache.commons.lang3.tuple.Pair;
import software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;

import java.io.File;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.stream.Collectors;

import static java.lang.String.format;
import static org.apache.commons.lang3.StringUtils.split;

public class TLKernelVerticle extends TLBaseVerticle {

    private static String bucket_name = "silver-dsnp";
    private static final String packageName = "java:com.tracelink.tde.sdk.examples.BootVerticle";
    private final Map<String, Pair<String, String>> deploymentIds = Maps.newHashMap();
    private static Logger logger = LoggerFactory.getLogger(TLKernelVerticle.class);

    protected String getVerticleName() {
        return getClass().getSimpleName();
    }

    protected void run() {

        TLConfigRetriever tlConfigRetriever = new TLConfigRetriever(vertx);
        tlConfigRetriever.initialize(this::onConfigChange);
        tlConfigRetriever.rxGetConfig()
                .doOnSuccess(x -> logger.info("Config retrieved: ", x.encodePrettily()))
                .doOnSuccess(this::processConfig)
                .doOnError(e -> logger.error("Failed to retrieve config", e))
                .subscribe();

        // TODO On change listener
        // tlConfigRetriever.registerListener();

        Router router = Router.router(vertx);

        // TODO Needs to be revisted, this is a simple health check to start
        HealthCheckHandler healthCheckHandler = HealthCheckHandler.createWithHealthChecks(HealthChecks.create(vertx));
        router.get("/health").handler(healthCheckHandler);

        // TODO Also needs revisting to consolidate metrics
        router.get("/metrics").handler(this::getMetrics);

        vertx.createHttpServer()
                .requestHandler(router)
                .listen(Integer.valueOf(System.getProperty("port", "9000")));
    }

    @Override
    protected void stopDelegates() throws Exception {

    }

    @Override
    protected void initializeDelegates() {

    }

    @Override
    public void registerConsumers() {

    }

    private void onConfigChange(ConfigChange configChange) {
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

        deployList.forEach(this::deployVerticle);
    }

    private void processConfig(JsonObject obj) {
        Optional.ofNullable(obj)
                .map(o -> o.getString("jarlist"))
                .map(str -> Lists.newArrayList(split(str, ",")))
                .stream()
                .flatMap(Collection::stream)
                .forEach(this::deployVerticle);
    }



    private void storeDeploymentId(String jarName, Pair<String, String> deploymentIdAndIsoGroup) {
        logger.info(String.format("Deployment ID [%s], Iso Group [%s]",
                deploymentIdAndIsoGroup.getLeft(), deploymentIdAndIsoGroup.getRight()));
        deploymentIds.put(jarName, deploymentIdAndIsoGroup);
    }

    private void processDeploymentResult(String jarName, String isoGroup, AsyncResult<String> result) {
        if (result.failed()) {
            logger.error("Deployment Failed", result.cause());
        } else {
            logger.info("Deployment succeeded");
            storeDeploymentId(jarName, Pair.of(result.result(), isoGroup));
        }
    }

    private void deployVerticle(String jarName) {
        logger.info(format("Starting deployment [%s]", jarName));
        downloadJarFromBucket(jarName)
                .doOnSuccess(response -> {
                    logger.info("Jar downloaded");
                    String currentDir = System.getProperty("user.dir");
                    String isoGroup = UUID.randomUUID().toString();
                    vertx.deployVerticle(packageName, new DeploymentOptions()
                                    .setIsolationGroup(isoGroup)
                                    .setExtraClasspath(Lists.newArrayList(currentDir + "/" + jarName)),
                            res -> processDeploymentResult(jarName, isoGroup, res));
                })
                .doOnError(e -> {
                    logger.error("Error in deploying verticle", e);
                }).subscribe();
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

        final ProfileCredentialsProvider cred
                = ProfileCredentialsProvider.create();

        final S3AsyncClient s3 = S3AsyncClient.builder()
                .credentialsProvider(cred).region(Region.US_EAST_1).build();

        String currentDir = System.getProperty("user.dir");
        File outputFile = new File(currentDir + "/" + jarName);

        if (outputFile.exists()) {
            logger.info("File exists");
            return Single.just(jarName);
        } else {
            outputFile.getParentFile().mkdirs();
            CompletableFuture<GetObjectResponse> response = s3.getObject(builder -> downloadJarReq(jarName, builder),
                    AsyncResponseTransformer.toFile(outputFile));

            return Single.fromFuture(response)
                    .map(x -> jarName);
        }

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

}
