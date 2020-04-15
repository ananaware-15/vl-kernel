package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.authzclient.opa.OpaConfigurationConstants;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.utils.InitialSettings;
import com.tracelink.dnp.sdk.utils.VerticleHelper;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.io.InputStream;
import java.nio.charset.Charset;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.ModuleContext.getModuleContext;
import static com.tracelink.dnp.sdk.utils.Utils.createStartUpLogger;

public class TLApplicationVerticle extends TLBaseVerticle {
    public static final String EVENTS_KEY = "events";
    public static final String TYPES_KEY = "types";
    public static final String RELATIONSHIPS_KEY = "relationships";
    private static final List<String> SCHEMA_DIRS = Collections.unmodifiableList(
            Lists.newArrayList(
                    "/schemas/types",
                    "/schemas/relationships",
                    "/schemas/events"));

    private InternalDelegate internalDelegate;
    private LegacyApplicationVerticleDelegate legacyDelegate;

    @Override
    protected String getVerticleName() {
        return this.getClass().getName();
    }

    /**
     * Rx method to start ApplicationVerticle
     *
     * @return Completable
     */
    @Override
    protected Completable onStartup() {
        return internalDelegate.onStartup()
                .andThen(Completable.defer(this::initializePolicyClient));
    }

    /**
     * Rx method to stop the ApplicationVerticle
     *
     * @return Completable
     */
    @Override
    protected Completable onStop() {
        return internalDelegate.onStop();
    }

    /**
     * Rx method to unregister services
     *
     * @return Completable
     */
    @Override
    public Completable rxUnRegisterConsumers() {
        return internalDelegate.rxUnRegisterConsumers();
    }

    @Override
    public void registerConsumers() {
        legacyDelegate = new LegacyApplicationVerticleDelegate(this);
        AnnotationProcessor annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader());
        getModuleContext()
                .toSingle()
                .flatMap(ctx -> annotationProcessor.findAnnotatedClasses(ctx.getJar(),
                        getBasePackageForEvents(), TLHandler.class))
                .map(listClasses -> {
                    if (CollectionUtils.isNotEmpty(listClasses)) {
                        Class handlerClazz = listClasses.get(0);
                        if (DnpEventHandler.class.isAssignableFrom(handlerClazz)) {
                            return new DnpApplicationVerticleDelegate(this);
                        }
                        if (DnpEventHandlerRx.class.isAssignableFrom(handlerClazz)) {
                            return new DnpApplicationVerticleDelegateRx(this);
                        }
                    }

                    return legacyDelegate;
                })
                .onErrorReturnItem(legacyDelegate)
                .doOnSuccess(helper -> internalDelegate = helper)
                .flatMapCompletable(delegate -> delegate.registerConsumers(annotationProcessor))
                .andThen(new VerticleHelper(internalDelegate.defaultLogger,
                        internalDelegate.getVertex(),
                        internalDelegate.initialSettings)
                        .loadSeedDataWithRetry())
                .subscribe();
    }

    protected String getBasePackageForEvents() {
        return "";
    }

    protected String getBasePackageForHandlers() {
        return "";
    }

    /**
     * Note that at the moment only the legacy delegate can initialize the PolicyLoader
     * since it relies on the legacy context
     */
    private Completable initializePolicyClient() {
        if (legacyDelegate.initialSettings.getEnableAuthz()) {
            return ModuleContext.getModuleContext()
                    .map(ModuleContext::getApplicationId)
                    .toSingle()
                    .map(appId -> TLPolicyLoader.init(legacyDelegate.startupContext, legacyDelegate.getVertex(),
                            OpaConfigurationConstants.OPA_CLIENT_PORT,
                            appId,
                            legacyDelegate.initialSettings.getPolicyLoaderIntervalMs(),
                            legacyDelegate.defaultLogger))
                    .flatMapCompletable(TLPolicyLoader::startPolicyLoading);
        } else {
            return Completable.complete();
        }
    }

    abstract static class InternalDelegate {
        InitialSettings initialSettings;
        ContextLogger defaultLogger;
        TLApplicationVerticle parent;

        InternalDelegate(TLApplicationVerticle parent) {
            this.parent = parent;
        }

        abstract Completable registerEventsAndAppModules(ModuleContext moduleContext,
                                                         AnnotationProcessor annotationProcessor);

        /**
         * This method is implemented by all Application Verticles
         * Includes the logic to start the app
         *
         * @return Completable
         */
        abstract Completable onStartup();

        /**
         * This method is implemented by all Application Verticles
         * Includes the logic to shutdown the app
         *
         * @return Completable
         */
        abstract Completable onStop();

        /**
         * This method is implemented by all Application Verticles
         * Includes the logic to unregister services
         *
         * @return Completable
         */
        abstract Completable rxUnRegisterConsumers();

        io.vertx.reactivex.core.Vertx getVertex() {
            return parent.vertx;
        }

        /**
         * Method to register consumers
         */
        Completable registerConsumers(AnnotationProcessor annotationProcessor) {
            defaultLogger = createStartUpLogger(getVertex(), "default", "startup", "prometheus",
                    parent.getClass(), baseLogger.getLicensePlate());
            defaultLogger.info("IS DEBUG ENABLED {}, IS INFO ENABLED {}, IS ERROR ENABLED {}, IS WARN ENABLED {},"
                            + " IS TRACE ENABLED {} ", baseLogger.isDebugEnabled(), baseLogger.isInfoEnabled(),
                    baseLogger.isErrorEnabled(), baseLogger.isWarnEnabled(), baseLogger.isTraceEnabled());
            return getModuleContext()
                    .mapTry(mctx -> {
                        initialSettings = new InitialSettings(mctx.getConfigMap(), mctx);
                        if (Objects.isNull(initialSettings.getInternalHeader())) {
                            defaultLogger.error("Failed to create internal header, "
                                            + "missing required configuration settings.  Config={}",
                                    Json.encode(mctx.getConfigMap()));
                            throw new IllegalArgumentException("Failed to create internal header");
                        }
                        return mctx;
                    })
                    .onFailure(err -> defaultLogger.error("Error While generating initial settings for module", err))
                    .map(moduleContext -> {
                        if (parent.getBasePackageForEvents().length() == 0
                                && (moduleContext.getJar() == null
                                && moduleContext.getDeployedAt() == null)) {
                            // Local mode doesn't have jar file, so it shouldn't fail
                            if (!parent.isLocal) {
                                throw new IllegalStateException("Jar must be configured: jar is null"
                                        + " and deployedAt is null");
                            }
                        }
                        return moduleContext;
                    })
                    .onSuccess(moduleContext -> {
                        defaultLogger.info(StringUtils.join("Module Context Formed For Module: ",
                                moduleContext.getModuleName(), " applicationName: ", moduleContext.getAppName(),
                                " applicationId: ", moduleContext.getApplicationId(), " manifestIds: ",
                                moduleContext.getManifestIds(), " appversionIds: ", moduleContext.getAppversionIds(),
                                " deploymentName: ", moduleContext.getDeploymentName()));
                        if (!parent.disableRouting) {
                            defaultLogger.info("Routing is enabled, prefix is: " + moduleContext.getPrefix());
                        }
                    })
                    .toSingle()
                    .flatMapCompletable(moduleCtx -> this.registerEventsAndAppModules(moduleCtx, annotationProcessor));
        }

        /**
         * Method to load schemas from file locations to cache
         *
         * @param moduleContext ModuleContext used for getting app and module name
         * @param classHandler  Class used to load resources
         * @return Completable
         */
        static Completable loadSchemasToCacheRepo(ModuleContext moduleContext, Class<?> classHandler,
                                                  ContextLogger logger) {
            String appName = moduleContext.getAppName();
            String moduleName = moduleContext.getModuleName();
            return listTypesRelationshipsAndEvents(classHandler)
                    .flatMapCompletable(listOfRelationshipsAndEvents ->
                            Observable.fromIterable(listOfRelationshipsAndEvents)
                                    .flatMapSingle(filePath ->
                                            Single.fromCallable(() ->
                                                    ResourceUtils.loadResource(filePath, classHandler))
                                                    .map(schema -> {
                                                        // saving folder name and event name as key
                                                        // eg events/something.json.v1, types/something.json.v2
                                                        String[] locationArray = filePath.split("/");
                                                        int length = locationArray.length;
                                                        String key = locationArray[length - 2] + "/"
                                                                + locationArray[length - 1];
                                                        return Pair.of(key, schema);
                                                    }))
                                    .toMap(Pair::getLeft, Pair::getRight)
                                    .flatMapCompletable(mapOfTypesAndSchema ->
                                            SchemasRepo.getInstance(logger)
                                                    .appendSchemasForApp(appName, mapOfTypesAndSchema)))
                    //printing schemas that were loaded
                    .doOnComplete(() -> {
                        Map<String, String> schemasForApp = SchemasRepo.getInstance(logger).getSchemasForApp(appName);
                        logger.info("{} schemas loaded for app:{} from module:{}",
                                schemasForApp.size(), appName, moduleName);
                        logger.info("The schemas are listed below:");
                        schemasForApp.forEach((eventName, schema) -> logger.info("Schema for: " + eventName));
                        logger.info("Done listing all schemas");
                    });
        }

        /**
         * Helper method to return list of file location containing schema for types and relationships
         *
         * @param classHandler module class
         * @return List of String
         */
        private static Single<List<String>> listTypesRelationshipsAndEvents(Class<?> classHandler) {
            return Observable.fromIterable(SCHEMA_DIRS)
                    // filter out empty and null directory locations
                    .filter(StringUtils::isNotEmpty)
                    .flatMapIterable(location -> {
                        InputStream resourceStream = classHandler.getResourceAsStream(location);
                        List<String> listOfSchemas = Try.of(() ->
                                IOUtils.readLines(resourceStream, Charset.defaultCharset()))
                                .orElse(Lists.newArrayList())
                                .stream()
                                .map(str -> location + "/" + str)
                                .collect(Collectors.toList());
                        // close resource stream to prevent leak
                        if (Objects.nonNull(resourceStream)) {
                            resourceStream.close();
                        }
                        return listOfSchemas;
                    })
                    .toList();
        }
    }
}
