package com.tracelink.dsnp.kernal;

import com.amazonaws.auth.AWSCredentials;
import com.amazonaws.auth.BasicAWSCredentials;
import com.amazonaws.auth.DefaultAWSCredentialsProviderChain;
import com.google.common.collect.Lists;
import com.tracelink.ade.sdk.config.TLConfigRetriever;
import com.tracelink.dsnp.kernal.factory.StorageFactory;
import io.reactivex.Completable;
import io.reactivex.SingleOnSubscribe;
import io.vertx.config.ConfigRetrieverOptions;
import io.vertx.config.ConfigStoreOptions;
import io.vertx.core.AsyncResult;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.VertxOptions;
import io.vertx.core.json.JsonArray;
import io.vertx.core.json.JsonObject;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;

import io.vertx.ext.dropwizard.DropwizardMetricsOptions;
import io.vertx.reactivex.config.ConfigRetriever;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.core.eventbus.EventBus;
import io.vertx.reactivex.ext.dropwizard.MetricsService;
import io.vertx.reactivex.ext.healthchecks.HealthCheckHandler;
import io.vertx.reactivex.ext.healthchecks.HealthChecks;
import io.vertx.reactivex.ext.web.Router;
import com.tracelink.ade.sdk.TLBaseVerticle;
import io.vertx.reactivex.ext.web.RoutingContext;
import org.apache.commons.io.FileUtils;

import java.io.File;
import java.io.FileOutputStream;
import java.util.ArrayList;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;

import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import io.vertx.core.Context;
import io.reactivex.Single;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;


/**
 * @author schitnis on 2019-01-31
 */

public  class TLKernalVerticalImpl extends TLBaseVerticle {
    private boolean started = true;
    private static String fileName = "";
    private static String bucket_name = "silver-dsnp";
    Router route;
    private static Logger log = LoggerFactory.getLogger(TLKernalVerticalImpl.class);


    protected String getVerticleName() {
        return "TLKernalVertical";
    }

    protected void run() {
        logger.info(getVerticleName());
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

    private void storeDeploymentId(String deploymentId) {
        logger.info("GOT DEPLOY ID: " + deploymentId);
        Storage storage = StorageFactory.getInMemoryBasedFactory();
        ArrayList<String> keyList = (ArrayList<String>)storage.get("kernal");

        if (keyList == null || keyList.isEmpty()) {
            storage.create("kernal", Lists.newArrayList().add(deploymentId));
        } else {
            storage.update("kernal", keyList.add(deploymentId));
        }
    }

    private void    processDeploymentResult(AsyncResult<String> result) {
        Optional.ofNullable(result)
               .filter(AsyncResult::succeeded)
                .map(AsyncResult::result)
                .ifPresentOrElse(this::storeDeploymentId, () -> logger.error("ERROR: "));
    }

    private void deployVerticle(String name, String isolationPath, String jarName) {
        try {
            downloadJarFromBucket(jarName).subscribe(() -> {
                String currentDir = System.getProperty("user.dir");
                vertx.deployVerticle("yo.YoHandler", new DeploymentOptions().setIsolationGroup("satish")
                        .setExtraClasspath(Lists.newArrayList(currentDir + "/" + jarName)),
                                this::processDeploymentResult);
            });
        } catch (Exception ex) {
            logger.error(ex);
        }
    }
    /**
     * <p>This method download jar from a given bucket.
     * </p>
     * @param jarName download jar from bucket
     * @return Returns completable object
     * @since 1.0
     */

    public Completable downloadJarFromBucket(String jarName) {

        Completable completable;
        final Context originalContext = vertx.getDelegate().getOrCreateContext();

        completable =  Completable.create(emmitter -> {

            final ProfileCredentialsProvider cred
                    = ProfileCredentialsProvider.create();

            final S3AsyncClient s3 = S3AsyncClient.builder()
                    .credentialsProvider(cred).region(Region.US_EAST_1).build();

            String currentDir = System.getProperty("user.dir");
            File file = new File(currentDir + "/" + jarName);
            new File(file.getParent()).mkdirs();
            FileUtils.deleteQuietly(file.getAbsoluteFile());
            fileName = jarName;

            single(s3.getObject(TLKernalVerticalImpl::downloadJarReq, AsyncResponseTransformer.toBytes()))
                    .subscribe(getRes -> {
                        byte[] bytes = getRes.asByteArray();
                        final File f = new File(currentDir + "/" + jarName);
                        FileOutputStream stream = new FileOutputStream(currentDir + "/" + jarName, true);
                        stream.write(bytes);
                        stream.flush();
                        stream.close();
                        Long totalbytes = getRes.response().contentLength();

                        if (f.length() == totalbytes) {
                            emmitter.onComplete();
                        }
                    }
                );
        });
        return completable;
    }





    protected static <T> Single<T> single(CompletableFuture<T> future) {
        final SingleOnSubscribe<T> sos = emitter ->
                future.handle((result, error) -> {
                    if (error != null) {
                        emitter.onError(error);
                    } else {
                        emitter.onSuccess(result);
                    }
                    return future;
                });
        return Single.create(sos);
    }


    private void fail(Throwable throwable) {
        throwable.printStackTrace();
    }


    private void processConfig(JsonObject obj) {
        if (obj.isEmpty()) {
            obj = obj.put("jarlist", "outputs/target/yo-App-1.0-SNAPSHOT-fat.jar");
        }
        String jarlist = obj.getString("jarlist");
        Lists.newArrayList(jarlist.split(",")).stream()
                .forEach(jarName -> deployVerticle("java:yo", "Pfizer", jarName));
    }


    private static GetObjectRequest.Builder  downloadJarReq(GetObjectRequest.Builder gor) {
        return gor.key(fileName).bucket(bucket_name);
    }


    @Override
    public void start(io.vertx.core.Future<Void> startFuture) throws Exception {

        vertx = Vertx.vertx(new VertxOptions().setMetricsOptions(
                new DropwizardMetricsOptions().setJmxEnabled(true)
        ));

        String currentDir = System.getProperty("user.dir");

        String serviceHost = System.getenv("KUBERNETES_SERVICE_HOST");

        if ( serviceHost == null) {

            ConfigStoreOptions fileStore = (new ConfigStoreOptions()).setType("file").setOptional(true)
                    .setConfig((new JsonObject()).put("path", System.getProperty("config.file", "config.json")));
            ConfigStoreOptions envStore = (new ConfigStoreOptions()).setType("env").setOptional(true)
                    .setConfig((new JsonObject()).put("keys", (new JsonArray()).add("PROVIDER")
                            .add("BUILD_NUMBER").add("PACKAGE_NAME").add("PACKAGE_VERSION").add("NAMESPACE")));
            ConfigRetrieverOptions options = (new ConfigRetrieverOptions()).addStore(fileStore).addStore(envStore);
            ConfigRetriever retriever = ConfigRetriever.create(this.vertx, options);
            retriever.rxGetConfig().doOnSuccess(o -> processConfig(o)).subscribe();
        } else {
            tlConfigRetriever = new TLConfigRetriever(vertx);
            tlConfigRetriever.rxGetConfig()
                    .doOnSuccess(o -> processConfig(o))
                    .subscribe();
        }

        router = Router.router(vertx);
        HealthCheckHandler healthCheckHandler1 = HealthCheckHandler.create(vertx);

        HealthCheckHandler healthCheckHandler2 = HealthCheckHandler.createWithHealthChecks(HealthChecks.create(vertx));
        router.get("/health").handler(healthCheckHandler2);
        router.get("/metrics").handler(this::getMetrics);
        vertx.createHttpServer().requestHandler(router).listen(9000);
    }


    public static void main(String []args) {
        Vertx vert = Vertx.vertx();
        vert.deployVerticle(new TLKernalVerticalImpl());
    }

    /**
     * <p>This method sget metrics from event bus
     * </p>
     * @param context Routing context
     * @since 1.0
     */
    public void getMetrics(RoutingContext context) {
        JsonObject service = null;
        MetricsService metricsService = null;
        metricsService = MetricsService.create(vertx);
        service = metricsService.getMetricsSnapshot(vertx);
        context.response().end(service.encodePrettily());
    }

}
