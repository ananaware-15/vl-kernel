/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.kernel.deploy;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.kernel.MessageRegistries;
import com.tracelink.dnp.kernel.TLLoaderManager;
import com.tracelink.dnp.kernel.utils.ModuleContextUtils;
import com.tracelink.dnp.pojos.kernel.DeploymentConfig;
import com.tracelink.dnp.sdk.TLApplicationVerticle;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.exceptions.TooManyRetriesException;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.startup.mpf.EmMpfMetadataInitializer;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.TitleBanner;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Flowable;
import io.reactivex.Maybe;
import io.reactivex.Scheduler;
import io.reactivex.Single;
import io.reactivex.functions.BiFunction;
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
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.services.s3.S3AsyncClient;

import java.io.File;
import java.nio.file.Path;
import java.util.Collections;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

public class VerticleDeployer {

    private final String currentDir = System.getProperty("user.dir");
    private final Vertx vertx;
    private final String artifactBucket;
    private final DeploymentConfig deploymentConfig;
    private final TLLoaderManager loaderManager;
    private final Scheduler scheduler;
    private final S3AsyncClient s3Client;
    private final ModuleContext moduleContext;
    private final ContextLogger logger;
    private final int maxDownloadAttempts = 3;

    /**
     * Construct verticle deployer.
     *
     * @param vertx            - Vertx instance
     * @param artifactBucket   - S3 bucket name for artifacts
     * @param deploymentConfig - Deployment configuration
     * @param baseLogger       - Base context logger
     * @param loaderManager    - Loader manager
     * @param scheduler        - Schedule to use after finished with AWS
     * @param s3Client         - S3 client
     * @param moduleContext    - Module context
     */
    public VerticleDeployer(Vertx vertx,
                            String artifactBucket,
                            DeploymentConfig deploymentConfig,
                            ContextLogger baseLogger,
                            TLLoaderManager loaderManager,
                            Scheduler scheduler,
                            S3AsyncClient s3Client,
                            ModuleContext moduleContext) {
        this.vertx = vertx;
        this.artifactBucket = artifactBucket;
        this.deploymentConfig = deploymentConfig;
        this.loaderManager = loaderManager;
        this.scheduler = scheduler;
        this.s3Client = s3Client;
        this.moduleContext = moduleContext;
        this.logger = Utils.createLogger(GlobalConstants.STARTUP_DATASPACE, "deploy",
                GlobalConstants.LOGGER_OWNER_ID, VerticleDeployer.class,
                baseLogger.createChildLogger().getLicensePlate(), moduleContext);

        this.logger.addBusinessContext(Map.of(
                "applicationId", moduleContext.getApplicationId(),
                "manifestId", moduleContext.getManifestId(),
                "moduleName", moduleContext.getModuleName()
        ));
    }

    /**
     * Get context logger for the deployer.
     *
     * @return Context logger
     */
    public ContextLogger getLogger() {
        return logger;
    }

    /**
     * Download the artifact from S3 and extract.
     *
     * @return DeploymentData
     */
    public Single<DeploymentData> downloadArtifactFromBucketAndExtract() {
        String artifact = ModuleContextUtils.getArtifactName(moduleContext);
        logger.info("Downloading {} artifact [{}]", moduleContext.getModuleType(), artifact);

        Single<String> downloadChain;
        File outputFile = new File(currentDir + "/" + artifact);
        if (outputFile.exists()) {
            logger.info("File {} exists, skipping download", artifact);
            downloadChain = Single.just(artifact);
        } else {
            downloadChain = Single.fromCallable(() -> outputFile.getParentFile().mkdirs())
                    .flatMap(x -> getFile(artifact, outputFile))
                    .doOnSuccess(file -> logger.info("Downloaded [{}] to [{}]",
                            artifact, file.getAbsolutePath()))
                    .doOnError(ex -> logger.error("Failed to download [" + artifact + "]", ex))
                    .map(file -> artifact);
        }

        return downloadChain.flatMap(ign ->
                Try.of(DeploymentData::new)
                        .map(dd -> dd.withModuleContext(moduleContext))
                        .map(dd -> dd.withArtifactName(artifact))
                        .map(dd -> dd.withArtifactLocation(currentDir + "/" + artifact))
                        .map(dd -> dd.withArtifact(new File(dd.getArtifactLocation())))
                        .toSingle())
                .flatMap(VerticleDeployer::expandJarToTmpDir)
                .flatMap(VerticleDeployer::createTemplateVerticle);
    }

    /**
     * Deploy the module.
     *
     * @param deploymentData - Deployment data
     * @return DeploymentData and ISO group
     */
    public Single<Pair<DeploymentData, String>> deploy(DeploymentData deploymentData) {
        return new EmMpfMetadataInitializer(vertx, moduleContext.getAppName(), moduleContext.getModuleName(), logger)
                .createEMStartupMPFMetadataIfNotExists()
                .onErrorComplete()
                .andThen(Single.defer(() -> invokeDeploy(deploymentData)
                        .doOnSuccess(res -> logger.info("Deployment succeeded")))
                        .doOnError(e -> logger.error("Error in deploying verticle", e)));
    }

    private Single<File> getFile(String jarName, File outputFile) {
        logger.info("Attempting download [{}:{}] to [{}]", artifactBucket, jarName, outputFile.getAbsolutePath());

        var getFuture =
                s3Client.getObject(builder -> builder.bucket(artifactBucket).key(jarName),
                        AsyncResponseTransformer.toFile(outputFile));
        BiFunction<Throwable, Integer, Pair<Throwable, Integer>> onRetry = (ex, retryCount) -> {
            String msg = String.format("Failed attempting download [%s:%s] to [%s], retry %d/%d",
                    artifactBucket, jarName, outputFile.getAbsolutePath(), retryCount, maxDownloadAttempts);
            logger.error(msg, ex);
            if (retryCount >= maxDownloadAttempts) {
                DefaultMetricRegistry.instance(moduleContext).counter(
                        VerticleDeployer.class,
                        "max_download_failures"
                ).increment();
                String maxRetriesMsg = String.format("Max retries attempting download [%s:%s] to [%s]",
                        artifactBucket, jarName, outputFile.getAbsolutePath());
                logger.error(maxRetriesMsg, ex);
                throw new TooManyRetriesException(ex);
            }
            return Pair.of(ex, retryCount);
        };

        return RxUtils.fromFuture(getFuture)
                .retryWhen(e -> e.zipWith(Flowable.range(1, maxDownloadAttempts), onRetry)
                        .delay(5, TimeUnit.SECONDS)
                        .flatMap(pair -> Flowable.just(pair.getRight())))
                .observeOn(scheduler)
                .map(resp -> outputFile);
    }

    private Single<Pair<DeploymentData, String>> invokeDeploy(DeploymentData deploymentData) {
        final String isoGroup = UUID.randomUUID().toString();
        TitleBanner.logSection(logger, String.format("STARTING DEPLOY %s : %s [%s]",
                moduleContext.getManifestId(), moduleContext.getModuleName(), deploymentData.getArtifactName()));

        return Maybe.just(deploymentData)
                .map(dd -> createDeploymentOptions(isoGroup, dd))
                .flatMapSingle(this::vertxDeployVerticle)
                .map(dd -> Pair.of(dd, isoGroup))
                .doOnSuccess(res -> logger.info("Finished deploying"))
                .doOnError(e -> logger.error("Error in deploying verticle", e));
    }

    private static Single<DeploymentData> expandJarToTmpDir(DeploymentData dd) {
        return ResourceUtils.expandJarToTempDirectory(dd.getArtifact().getPath())
                .toSingle()
                .map(Path::toAbsolutePath)
                .map(Path::normalize)
                .map(dd::withExpandedPath);
    }

    private static Single<DeploymentData> createTemplateVerticle(DeploymentData dd) {
        return ResourceUtils.createTemplateVerticle(dd.getExpandedPath())
                .map(dd::withTemplateVerticle)
                .toSingle();
    }

    private DeploymentData createDeploymentOptions(String isoGroup, DeploymentData deploymentData) {
        Path paths = deploymentData.getExpandedPath();
        deploymentData.withIsoGroup(isoGroup)
                .withExtraClasspath(Collections.singletonList(paths.toString()));

        JsonObject jsonDepOptions = new JsonObject();
        var depOptions = new DeploymentOptions(jsonDepOptions)
                .setConfig(createDeploymentOptionsConfig(deploymentData));
        return deploymentData.withDeploymentOptions(depOptions);
    }

    private JsonObject createDeploymentOptionsConfig(DeploymentData deploymentData) {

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
                .put("projectId", moduleContext.getProjectId())
                .put("aws", moduleContext.getAws())
                .put("moduleConfigMap", moduleConfigMap);

        logger.info("Config to deploy module is: " + config.toString());

        return config;
    }

    private Single<DeploymentData> vertxDeployVerticle(DeploymentData dd) {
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
        TLMessageHandlerRegistry messageHandlerRegistry = getTlMessageHandlerRegistry(registries.getRight(), logger);

        return fromFuture(p.future())
                .map(Callable::call)
                .map(verticle -> (TLApplicationVerticle) verticle)
                .doOnSuccess(verticle -> verticle.setMessageRegistries(pipelineManagerRegistry, messageHandlerRegistry))
                .flatMap(verticle -> vertx.rxDeployVerticle(verticle, dd.getDeploymentOptions())
                        .doOnSuccess(s -> dd.withDeployedVerticle(verticle)))
                .doOnSuccess(id -> {
                    if (holder != null) {
                        holder.setDeploymentId(id);
                    }
                })
                .map(dd::withDeploymentId)
                .doOnError(err -> logger.error("Error While Deploying Verticle: [" + dd.getArtifactName() + "]", err))
                .retryWhen((Flowable<Throwable> flowable) -> flowable.take(3).delay(2000, TimeUnit.MILLISECONDS));
    }

    /**
     * Get the Message Handler Registry for an app. Creates a new one if one does not exist.
     *
     * @param msgHandlerRegistries Map of appName to Message Handler Registries
     * @param contextLogger        ContextLogger
     * @return TLMessageHandlerRegistry instance for that app
     */
    protected synchronized TLMessageHandlerRegistry getTlMessageHandlerRegistry(
            Map<String, TLMessageHandlerRegistry> msgHandlerRegistries, ContextLogger contextLogger) {
        return msgHandlerRegistries.computeIfAbsent(moduleContext.getAppName(), name -> {
            contextLogger.info("Message Handler Registry is null for app {}. Creating a new one",
                    moduleContext.getAppName());
            return new TLMessageHandlerRegistry();
        });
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
