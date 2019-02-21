package com.tracelink.tde.kernel;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.tde.sdk.TLBaseVerticle;
import com.tracelink.tde.sdk.config.TLConfigRetriever;
import com.tracelink.tde.sdk.functional.Try;
import io.reactivex.Flowable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.config.ConfigChange;
import io.vertx.core.AsyncResult;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.json.JsonObject;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.core.Future;
import io.vertx.reactivex.ext.dropwizard.MetricsService;
import io.vertx.reactivex.ext.healthchecks.HealthCheckHandler;
import io.vertx.reactivex.ext.healthchecks.HealthChecks;
import io.vertx.reactivex.ext.web.Router;
import io.vertx.reactivex.ext.web.RoutingContext;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.profiles.ProfileFile;
import software.amazon.awssdk.profiles.ProfileFile.Type;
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
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.jar.JarFile;
import java.util.jar.Manifest;
import java.util.stream.Collectors;

import static java.lang.String.format;
import static org.apache.commons.lang3.StringUtils.split;

public class TLKernelVerticle extends TLBaseVerticle {

    private static String bucket_name = "silver-dsnp";
    private final String currentDir = System.getProperty("user.dir");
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

        Single.merge(deployList.stream()
                .map(this::deployVerticle)
                .collect(Collectors.toList()))
                .subscribe();
    }

    private void processConfig(JsonObject obj) {
        var deploys = Optional.ofNullable(obj)
                .map(o -> o.getString("jarlist"))
                .map(str -> Lists.newArrayList(split(str, ",")))
                .stream()
                .flatMap(Collection::stream)
                .map(this::deployVerticle)
                .collect(Collectors.toList());

        Single.merge(deploys)
                .subscribe();
    }

    private Try<String> getMainVerticleFromManifest(String jarName) {
        return Try.of(() -> new JarFile(currentDir + "/" + jarName))
                .mapTry(JarFile::getManifest)
                .map(Manifest::getMainAttributes)
                .map(attr -> attr.getValue("Main-Verticle"))
                .filter(StringUtils::isNotEmpty)
                .map(name -> "java:" + name)
                .onSuccess(name -> logger.info(String.format("Got Main-Verticle Name [%s]", name)))
                .onFailure(name -> logger.error("Failed to get Main-Verticle Name", name));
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
        DeploymentOptions options = new DeploymentOptions()
                .setIsolationGroup(isoGroup)
                .setExtraClasspath(Lists.newArrayList(currentDir + "/" + jarName));
        return getMainVerticleFromManifest(jarName)
                .map(name -> vertx.rxDeployVerticle(name, options))
                .getOrElseGet(Single::error)
                .map(res -> Pair.of(res, isoGroup))
                .doOnSuccess(res -> logger.info("Done"))
                .doOnError(e -> logger.error("Error in deploying verticle", e));
    }

    private Single<Pair<String, String>> deployVerticle(String jarName) {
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

        File creds = new File("/home/root/.aws/credentials");
        ProfileFile profileFile = ProfileFile.builder()
                .content(creds.toPath())
                .type(Type.CREDENTIALS)
                .build();

        logger.info("CREDS? [" + creds.exists() + "]");

        final ProfileCredentialsProvider cred = ProfileCredentialsProvider.builder()
                .profileFile(profileFile)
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

}
