/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.kernel.deploy;

import com.tracelink.dnp.adminutils.startup.mpf.MPFMetadataInitializer;
import com.tracelink.dnp.adminutils.startup.mpf.MPFMetadataInitializerRegistry;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.kernel.MessageRegistries;
import com.tracelink.dnp.kernel.TLLoaderManager;
import com.tracelink.dnp.kernel.configs.DeploymentConfig;
import com.tracelink.dnp.kernel.utils.ModuleContextUtils;
import com.tracelink.dnp.sdk.TLApplicationVerticle;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import com.tracelink.dnp.sdk.exceptions.TooManyRetriesException;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Flowable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.reactivex.functions.BiFunction;
import io.reactivex.schedulers.Schedulers;
import io.reactivex.subjects.SingleSubject;
import io.vertx.core.DeploymentOptions;
import io.vertx.core.Future;
import io.vertx.core.Promise;
import io.vertx.core.Verticle;
import io.vertx.core.impl.JavaVerticleFactory;
import io.vertx.core.impl.VerticleManager;
import io.vertx.core.json.JsonObject;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.lang3.tuple.Pair;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;

import java.io.File;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

public class VerticleDeployer {

    private static final String JS_ARTIFACT_BUCKET = "jsArtifactBucket";

    private final String currentDir = System.getProperty("user.dir");
    private final Vertx vertx;
    private final String artifactBucket;
    private final DeploymentConfig deploymentConfig;
    private final TLLoaderManager loaderManager;
    private final ContextLogger logger;
    private final int maxDownloadAttempts = 3;

    /**
     * Construct verticle deployer.
     *
     * @param vertx            - Vertx instance
     * @param artifactBucket   - S3 bucket name for artifacts
     * @param deploymentConfig - Deployment configuration
     * @param loaderManager    - Loader manager
     * @param logger           - Context logger
     */
    public VerticleDeployer(Vertx vertx,
                            String artifactBucket,
                            DeploymentConfig deploymentConfig,
                            TLLoaderManager loaderManager,
                            ContextLogger logger) {
        this.vertx = vertx;
        this.artifactBucket = artifactBucket;
        this.deploymentConfig = deploymentConfig;
        this.loaderManager = loaderManager;
        this.logger = logger;
    }

    /**
     * Deploy the module.
     *
     * @param moduleContext - Module context
     * @return DeploymentData and ISO group
     */
    public Single<Pair<DeploymentData, String>> deploy(ModuleContext moduleContext) {
        String artifact = ModuleContextUtils.getArtifactName(moduleContext);
        return MPFMetadataInitializerRegistry.getProvider()
                .getInitializer(vertx, moduleContext.getAppName(), moduleContext.getModuleName(), logger)
                .flatMapCompletable(MPFMetadataInitializer::createEMStartupMPFMetadataIfNotExists)
                .onErrorResumeNext(err -> {
                    logger.warn("An error occurred when initializing EM startup MPF metadata in Kafka and Redis."
                            + " Will try to continue deployment, but this metadata may need to be manually created "
                            + "for deployment to be successful.");
                    return Completable.complete();
                })
                .andThen(downloadArtifactFromBucket(artifact, moduleContext, logger)
                        .flatMap(targetName -> invokeDeploy(moduleContext, targetName, logger)
                                .doOnSuccess(res -> logger.info("Deployment succeeded for {}", targetName)))
                        .doOnError(e -> logger.error("Error in deploying verticle", e)));
    }

    private Single<String> downloadArtifactFromBucket(String artifact,
                                                      ModuleContext moduleContext,
                                                      ContextLogger logger) {
        logger.info("Downloading {} artifact [{}]", moduleContext.getModuleType(), artifact);

        String targetName = ModuleContextUtils.getArtifactNameUnique(moduleContext);
        File outputFile = new File(currentDir + "/" + targetName);
        if (outputFile.exists()) {
            logger.info("File {} exists, skipping download", artifact);
            return Single.just(targetName);
        } else {
            var cred = DefaultCredentialsProvider.builder().build();
            final S3AsyncClient s3 = S3AsyncClient.builder()
                    .credentialsProvider(cred).region(Region.US_EAST_1).build();

            return Single.fromCallable(() -> outputFile.getParentFile().mkdirs())
                    .flatMap(x -> getFile(moduleContext, s3, artifact, outputFile, logger))
                    .doOnEvent((file, ex) -> s3.close())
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
        String bucket = getS3Bucket(moduleContext);
        logger.info("Attempting download [{}:{}] to [{}]", bucket, jarName, outputFile.getAbsolutePath());

        var getFuture =
                s3.getObject(builder -> builder.bucket(bucket).key(jarName),
                        AsyncResponseTransformer.toFile(outputFile));
        BiFunction<Throwable, Integer, Pair<Throwable, Integer>> onRetry = (ex, retryCount) -> {
            String msg = String.format("Failed attempting download [%s:%s] to [%s], retry %d/%d",
                    bucket, jarName, outputFile.getAbsolutePath(), retryCount, maxDownloadAttempts);
            logger.error(msg, ex);
            if (retryCount >= maxDownloadAttempts) {
                DefaultMetricRegistry.instance(moduleContext).counter(
                        VerticleDeployer.class,
                        "max_download_failures"
                ).increment();
                String maxRetriesMsg = String.format("Max retries attempting download [%s:%s] to [%s]",
                        bucket, jarName, outputFile.getAbsolutePath());
                logger.error(maxRetriesMsg, ex);
                throw new TooManyRetriesException(ex);
            }
            return Pair.of(ex, retryCount);
        };

        return RxUtils.fromFuture(getFuture)
                .retryWhen(e -> e.zipWith(Flowable.range(1, maxDownloadAttempts), onRetry)
                        .delay(5, TimeUnit.SECONDS)
                        .flatMap(pair -> Flowable.just(pair.getRight())))
                .observeOn(Schedulers.io())
                .map(resp -> outputFile);
    }

    private String getS3Bucket(ModuleContext moduleContext) {
        return Try.success(moduleContext)
                .filter(ctx -> ctx.getModuleType() == ModuleType.JAVASCRIPT)
                .map(ModuleContext::getConfigMap)
                .map(cfg -> cfg.get(JS_ARTIFACT_BUCKET))
                .filter(Objects::nonNull)
                .map(Object::toString)
                .orElse(artifactBucket);
    }

    private Single<Pair<DeploymentData, String>> invokeDeploy(ModuleContext moduleContext,
                                                              String artifact,
                                                              ContextLogger logger) {
        final String isoGroup = UUID.randomUUID().toString();
        logger.info("Starting deployment [{}]", artifact);

        return Try.of(DeploymentData::new)
                .map(dd -> dd.withModuleContext(moduleContext))
                .map(dd -> dd.withArtifactName(artifact))
                .map(dd -> dd.withArtifactLocation(currentDir + "/" + artifact))
                .map(dd -> dd.withArtifact(new File(dd.getArtifactLocation())))
                .toMaybe()
                .flatMap(VerticleDeployer::expandJarToTmpDir)
                .flatMap(VerticleDeployer::createTemplateVerticle)
                .map(dd -> createDeploymentOptions(isoGroup, dd, logger))
                .flatMapSingle(dd -> vertxDeployVerticle(dd, logger))
                .map(dd -> Pair.of(dd, isoGroup))
                .doOnSuccess(res -> logger.info("Finished deploying [{}]", artifact))
                .doOnError(e -> logger.error("Error in deploying verticle [" + artifact + "]", e));
    }

    private static Maybe<DeploymentData> expandJarToTmpDir(DeploymentData dd) {
        return ResourceUtils.expandJarToTempDirectory(dd.getArtifact().getPath())
                .toMaybe()
                .map(Path::toAbsolutePath)
                .map(Path::normalize)
                .map(dd::withExpandedPath);
    }

    private static Maybe<DeploymentData> createTemplateVerticle(DeploymentData dd) {
        return ResourceUtils.createTemplateVerticle(dd.getExpandedPath())
                .map(dd::withTemplateVerticle)
                .toMaybe();
    }

    private DeploymentData createDeploymentOptions(String isoGroup,
                                                   DeploymentData deploymentData,
                                                   ContextLogger logger) {
        Path paths = deploymentData.getExpandedPath();
        deploymentData.withIsoGroup(isoGroup)
                .withExtraClasspath(Collections.singletonList(paths.toString()));

        JsonObject jsonDepOptions = new JsonObject();
        var depOptions = new DeploymentOptions(jsonDepOptions)
                .setConfig(createDeploymentOptionsConfig(deploymentData, logger));
        return deploymentData.withDeploymentOptions(depOptions);
    }

    private JsonObject createDeploymentOptionsConfig(DeploymentData deploymentData, ContextLogger logger) {

        String jarLocation = deploymentData.getArtifactLocation();
        Path paths = deploymentData.getExpandedPath();
        ModuleContext moduleContext = deploymentData.getModuleContext();
        Map<String, Object> moduleConfigMap = ModuleContextUtils.getModuleConfigMap(moduleContext);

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

    private Single<DeploymentData> vertxDeployVerticle(DeploymentData dd, ContextLogger logger) {
        var jvf = new JavaVerticleFactory();
        jvf.init(vertx.getDelegate());
        TLLoaderManager.ClassLoaderHolder holder = loaderManager.getClassLoader(dd);
        ClassLoader loader = holder != null ? holder.getLoader() : getCurrentClassLoader();

        final Promise<Callable<Verticle>> p = Promise.promise();
        try {
            jvf.createVerticle(dd.javaDeploymentName(), loader, p);
        } catch (Exception e) {
            return Single.error(e);
        }

        var registries = MessageRegistries.get();
        MPFMessagePipelineManagerRegistry pipelineManagerRegistry = registries.getLeft();
        TLMessageHandlerRegistry messageHandlerRegistry = registries.getRight();

        return fromFuture(p.future())
                .map(Callable::call)
                .map(verticle -> (TLApplicationVerticle) verticle)
                .doOnSuccess(verticle -> verticle.setMessageRegistries(pipelineManagerRegistry,
                        messageHandlerRegistry))
                .flatMap(verticle -> vertx.rxDeployVerticle(verticle, dd.getDeploymentOptions())
                        .doOnSuccess(s -> {
                            dd.withDeployedVerticle(verticle);
                        }))
                .doOnSuccess(id -> {
                    if (holder != null) {
                        holder.setDeploymentId(id);
                    }
                })
                .map(dd::withDeploymentId)
                .doOnError(err -> logger.error("Error While Deploying Verticle: [" + dd.getArtifactName() + "]", err))
                .retryWhen((Flowable<Throwable> flowable) -> flowable.take(3).delay(2000, TimeUnit.MILLISECONDS));
    }

    private static ClassLoader getCurrentClassLoader() {
        ClassLoader cl = Thread.currentThread().getContextClassLoader();
        if (cl == null) {
            cl = VerticleManager.class.getClassLoader();
        }
        return cl;
    }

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
}
