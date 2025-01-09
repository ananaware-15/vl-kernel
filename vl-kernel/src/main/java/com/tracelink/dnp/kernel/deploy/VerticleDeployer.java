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
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.repo.TLMessageHandlerRegistry;
import com.tracelink.dnp.sdk.startup.mpf.EmMpfMetadataInitializer;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.TitleBanner;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.ResourceUtils;
import io.reactivex.Flowable;
import io.reactivex.Maybe;
import io.reactivex.Single;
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

import java.nio.file.Path;
import java.util.Collections;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.concurrent.TimeUnit;

public class VerticleDeployer {

    private final Vertx vertx;
    private final DeploymentConfig deploymentConfig;
    private final TLLoaderManager loaderManager;
    private final DeploymentData deploymentData;
    private final ModuleContext moduleContext;
    private final ContextLogger logger;

    /**
     * Construct verticle deployer.
     *
     * @param vertx            - Vertx instance
     * @param deploymentConfig - Deployment configuration
     * @param baseLogger       - Base context logger
     * @param loaderManager    - Loader manager
     * @param deploymentData   - Deployment data
     */
    public VerticleDeployer(Vertx vertx,
                            DeploymentConfig deploymentConfig,
                            ContextLogger baseLogger,
                            TLLoaderManager loaderManager,
                            DeploymentData deploymentData) {
        this.vertx = vertx;
        this.deploymentConfig = deploymentConfig;
        this.loaderManager = loaderManager;
        this.deploymentData = deploymentData;
        this.moduleContext = deploymentData.getModuleContext();
        this.logger = Utils.createLogger(GlobalConstants.STARTUP_DATASPACE, "deploy",
                GlobalConstants.LOGGER_OWNER_ID, VerticleDeployer.class,
                baseLogger.createChildLogger().getLicensePlate(), moduleContext);
    }

    public ModuleContext getModuleContext() {
        return moduleContext;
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
     * Expand the artifact to /tmp and create the verticle template.
     *
     * @return The current instance, for chaining
     */
    public Single<VerticleDeployer> expandArtifactAndCreateVerticleTemplate() {
        return Single.just(deploymentData)
                .flatMap(this::expandJarToTmpDir)
                .flatMap(VerticleDeployer::createTemplateVerticle)
                .map(dd -> this);
    }

    /**
     * Deploy the module.
     *
     * @return DeploymentData and ISO group
     */
    public Single<Pair<DeploymentData, String>> deploy() {
        return new EmMpfMetadataInitializer(vertx,
                moduleContext.getApplicationName(),
                moduleContext.getModuleName(),
                logger)
                .createEMStartupMPFMetadataIfNotExists()
                .onErrorComplete()
                .andThen(Single.defer(() -> invokeDeploy(deploymentData)
                        .doOnSuccess(res -> logger.info("Deployment succeeded")))
                        .doOnError(e -> logger.error("Error in deploying verticle", e)));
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
                .onErrorResumeNext(e -> {
                    logger.error("Error in deploying verticle", e);
                    MPFMessagePipelineManagerRegistry pipelineManagerRegistry = MessageRegistries.get().getLeft();
                    return pipelineManagerRegistry.handleDeploymentFinishedInError(
                            Set.of(deploymentData.getModuleContext().getApplicationName()), e)
                            .doOnComplete(() -> logger.warn(() -> "Triggered stop after MPF deployment "
                                    + "encountered an error"))
                            .doOnError(ex -> logger.error("Failed to trigger stop after MPF deployment encountered "
                                    + "an error", ex))
                            .toSingleDefault(Pair.of(deploymentData, isoGroup)); // Fallback logic
                });
    }

    private Single<DeploymentData> expandJarToTmpDir(DeploymentData dd) {
        return ResourceUtils.expandJarToTempDirectory(dd.getArtifact().getPath())
                .toSingle()
                .map(Path::toAbsolutePath)
                .map(Path::normalize)
                .doOnSuccess(path -> logger.info("Artifact [{}] extracted to [{}]", dd.getArtifactName(), path))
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
                .put("appName", moduleContext.getApplicationName())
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
        TLLoaderManager.ClassLoaderHolder holder = loaderManager.getClassLoader(dd, logger);
        ClassLoader loader = holder != null ? holder.getLoader() : getCurrentClassLoader();

        final Promise<Callable<Verticle>> p = Promise.promise();
        try {
            jvf.createVerticle(dd.javaDeploymentName(), loader, p);
        } catch (Exception e) {
            return Single.error(e);
        }

        var registries = MessageRegistries.get();
        TLMessageHandlerRegistry messageHandlerRegistry = getTlMessageHandlerRegistry(registries.getRight(), logger);

        return fromFuture(p.future())
                .map(Callable::call)
                .map(verticle -> (TLApplicationVerticle) verticle)
                .doOnSuccess(verticle -> verticle.setMessageRegistries(messageHandlerRegistry))
                .flatMap(verticle -> vertx.rxDeployVerticle(verticle, dd.getDeploymentOptions())
                        .doOnEvent((success, exception) -> dd.withDeployedVerticle(verticle)))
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
        return msgHandlerRegistries.computeIfAbsent(moduleContext.getApplicationName(), name -> {
            contextLogger.info("Message Handler Registry is null for app {}. Creating a new one",
                    moduleContext.getApplicationName());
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
