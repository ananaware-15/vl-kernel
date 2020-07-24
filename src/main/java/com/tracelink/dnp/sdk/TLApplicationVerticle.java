package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.ApplicationModule;
import com.tracelink.dnp.api.TLEventHandler;
import com.tracelink.dnp.api.TLEventHandlerReactive;
import com.tracelink.dnp.api.annotation.TLApplicationModule;
import com.tracelink.dnp.api.annotation.TLConditionHandler;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.annotation.TLMessageHandler;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.api.handlers.messages.TLActivityMessageHandler;
import com.tracelink.dnp.api.handlers.messages.TLDeciderMessageHandler;
import com.tracelink.dnp.api.handlers.messages.TLNotificationMessageHandler;
import com.tracelink.dnp.api.handlers.messages.rx.TLActivityMessageHandlerRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLDeciderMessageHandlerRx;
import com.tracelink.dnp.api.handlers.messages.rx.TLNotificationMessageHandlerRx;
import com.tracelink.dnp.api.module.DnpApplicationModule;
import com.tracelink.dnp.api.module.rx.DnpApplicationModuleRx;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.OpaConfigurationConstants;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.handlers.conditions.ConditionKey;
import com.tracelink.dnp.sdk.healthcheck.ApplicationHealthCheck;
import com.tracelink.dnp.sdk.healthcheck.TldbHealthCheck;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.utils.CommonEventHandlerHelper;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.InitialSettings;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.sdk.utils.VerticleHelper;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;

import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.json.Json;

import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.io.InputStream;
import java.nio.charset.Charset;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.TLApplicationVerticle.InternalDelegate.ScanResultHelper;

@SuppressWarnings("rawtypes")
public class TLApplicationVerticle extends TLBaseVerticle {
    public static final String EVENTS_KEY = "events";
    public static final String TYPES_KEY = "types";
    public static final String RELATIONSHIPS_KEY = "relationships";
    private static final List<String> SCHEMA_DIRS = Collections.unmodifiableList(
            Lists.newArrayList(
                    "/schemas/types",
                    "/schemas/relationships",
                    "/schemas/events"));

    private LegacyApplicationVerticleDelegate legacyDelegate;
    private List<InternalDelegate> internalDelegates;
    private TLMessagePipelineManager messagePipelineManager;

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
        ContextLogger policyLogger = Utils.createLogger(
                Utils.STARTUP_DATASPACE, "authorization-manager:policy", Utils.STARTUP_OWNERID,
                getClass(), null, moduleContext);

        TLPolicyLoader.init(legacyDelegate.getVertex(),
                OpaConfigurationConstants.OPA_CLIENT_PORT, moduleContext.getApplicationId(),
                legacyDelegate.initialSettings.getPolicyLoaderIntervalMs(),
                policyLogger, moduleContext.getAppName());

        return Observable.fromIterable(internalDelegates).flatMapCompletable(InternalDelegate::onStartup)
                .andThen(Completable.defer(this::initializePolicyClient))
                .andThen(Completable.defer(this::loadAuthzSecretKeyFromVault))
                .andThen(Completable.defer(this::startHealthChecks))
                .andThen(Completable.fromAction(() -> baseLogger.info("Application module onStartup complete")));
    }

    /**
     * Rx method to stop the ApplicationVerticle
     *
     * @return Completable
     */
    @Override
    protected Completable onStop() {
        return Observable.fromIterable(internalDelegates)
                .flatMapCompletable(InternalDelegate::onStop)
                .andThen(Completable.fromAction(() -> baseLogger.info("Application module onStop complete")));
    }

    /**
     * Rx method to unregister services
     *
     * @return Completable
     */
    @Override
    public Completable rxUnRegisterConsumers() {
        return Single.just(moduleContext)
                .doOnSuccess(mdCtx -> baseLogger.info("Shutting down app {}, releasing resources ... ",
                        mdCtx.getAppName()))
                //removing schemas
                //TODO remove schemas per module as an enhancement
                // JIRA -> https://tracelink.jira.com/browse/TLNK-14144
//                .peek(mdCtx ->
//                        Try.run(() -> SchemasRepo.getInstance(baseLogger).removeSchemasForApp(mdCtx.getAppName())))
                .doOnSuccess(mdCtx -> baseLogger.info("Application {} successfully removed schemas ... ",
                        mdCtx.getAppName()))
                .flatMapObservable(moduleContext -> Observable.fromIterable(internalDelegates))
                .flatMapCompletable(InternalDelegate::rxUnRegisterConsumers);
    }

    @Override
    public void registerConsumers() {
        createDelegatesAndRegisterConsumers()
                .doOnError(err -> baseLogger.error("Failed to register handlers and modules", err))
                .andThen(Completable.defer(() -> new VerticleHelper(legacyDelegate.defaultLogger,
                        legacyDelegate.getVertex(),
                        legacyDelegate.initialSettings)
                        .loadSeedDataWithRetry()))
                .subscribe(
                        () -> baseLogger.debug("Successfully register consumers"),
                        err -> baseLogger.error("Failed to register consumers", err));
    }

    protected String getBasePackageForEvents() {
        return "";
    }

    protected String getBasePackageForHandlers() {
        return "";
    }

    private Completable createDelegatesAndRegisterConsumers() {
        baseLogger.info(StringUtils.join("Module Context Formed For Module: ", moduleContext.getModuleName(),
                ", applicationName: ", moduleContext.getAppName(),
                ", applicationId: ", moduleContext.getApplicationId(),
                ", manifestIds: ", moduleContext.getManifestIds(),
                ", appversionIds: ", moduleContext.getAppversionIds(),
                ", deploymentName: ", moduleContext.getDeploymentName()));
        if (!this.disableRouting) {
            baseLogger.info("Routing is enabled, prefix is: " + moduleContext.getPrefix());
        }

        legacyDelegate = new LegacyApplicationVerticleDelegate(this);
        this.internalDelegates = Lists.newArrayList(
                legacyDelegate,
                new DnpApplicationVerticleDelegate(this),
                new DnpApplicationVerticleDelegateRx(this));

        AnnotationProcessor annotationProcessor = new AnnotationProcessor(moduleContext.getModuleClassLoader());
        annotationProcessor.setDeployedAt(moduleContext.getDeployedAt());
        Single<ScanResultHelper> scanResultHelperSingle = scanForAnnotations(moduleContext, annotationProcessor);

        return scanResultHelperSingle
                .flatMapCompletable(scanResultHelper ->

                        Observable.fromIterable(internalDelegates)
                                .flatMapCompletable(delegate ->
                                        delegate.registerConsumers(moduleContext, scanResultHelper)
                                                .onErrorResumeNext(ex -> {
                                                    baseLogger.error("failed to register consumers", ex);
                                                    return Completable.complete();
                                                }))
                                .andThen(startMessagePipelineManager(moduleContext, scanResultHelper)
                                        //.andThen(condition)
                                ));
    }

    private void condition(/*pass in map*/) {
        //Create TLConditionEventHandler with Map
        //Follow through the registerConsumers with the following two changes:
        //The handler FQN will only be the topic (no prefix)
        //The constructor will have to be declared with the map
    }

    private Completable startMessagePipelineManager(ModuleContext moduleContext, ScanResultHelper scanResultHelper) {

        if (scanResultHelper.messageHandlersMap.size() == 0) {
            // No message handler scanned, no need to start message pipeline manager
            return Completable.complete();
        } else {
            return Single.just(MPFMessagePipelineManagerRegistry.getInstance().getTlMessagePipelineManager())
                    .map(msgPipelineManager -> {
                        this.messagePipelineManager = msgPipelineManager;
                        return msgPipelineManager;
                    })
                    .doOnError(err -> baseLogger.error("Fail to create message pipeline manager", err))
                    .flatMapCompletable(messagePipelineManager -> messagePipelineManager.start())
                    .doOnError(err -> baseLogger.error("Fail to start message pipeline manager", err))
                    .doOnComplete(() -> baseLogger.info("Successfully start the message pipeline"));
        }
    }

    /**
     * Method to scan event handler, message handler and TLApplicationModule
     *
     * @param moduleContext       - module context
     * @param annotationProcessor - annotationProcessor
     * @return a single of helper class to carry all scanned result
     */
    private Single<ScanResultHelper> scanForAnnotations(ModuleContext moduleContext,
                                                        AnnotationProcessor annotationProcessor) {
        Single<Map<Class, List<Class>>> eventHandlersMap = findTLHandlerClasses(moduleContext, annotationProcessor);
        Single<Map<Class, List<Class>>> modulesMap = findTLApplicationModuleClasses(moduleContext, annotationProcessor);
        // Scan to find message handlers
        Single<Map<Class, List<Class>>> messageHandlersMap = findTLMessageHandler(moduleContext, annotationProcessor);
        //Scan for conditions
        Single<Map<Class, CommonEventHandlerHelper>> conditionsMap = buildConditionMap(moduleContext,
                annotationProcessor);

        return Single.zip(eventHandlersMap, modulesMap, messageHandlersMap, conditionsMap,
                (events, modules, messages, conditions) -> {
                    // take care of edge cases if the event map is empty and
                    // if the TLConditionEventHandler.class is already
                    // present
                    // events.get(DnpApplicationVerticleDelegateRx.class).add(TLConditionEventHandler.class);
                    ScanResultHelper scannerResultHelper = new ScanResultHelper()
                            .withEventHandlersMap(events)
                            .withModulesMap(modules)
                            .withMessageHandlersMap(messages)
                            .withCommonHandlerInfo(conditions);
                    return scannerResultHelper;
                });
    }

    private Single<Map<Class, List<Class>>> findTLApplicationModuleClasses(ModuleContext moduleContext,
                                                                           AnnotationProcessor annotationProcessor) {
        Function<Class, Class> groupingFunction = moduleClass -> {
            if (ApplicationModule.class.isAssignableFrom(moduleClass)) {
                return LegacyApplicationVerticleDelegate.class;
            }
            if (DnpApplicationModule.class.isAssignableFrom(moduleClass)) {
                return DnpApplicationVerticleDelegate.class;
            }
            if (DnpApplicationModuleRx.class.isAssignableFrom(moduleClass)) {
                return DnpApplicationVerticleDelegateRx.class;
            }
            baseLogger.error(moduleClass.getName() + " class does not extend any supported modules");
            return Void.class;
        };
        baseLogger.debug("Scanning for modules");
        return annotationProcessor.findAnnotatedClasses(moduleContext.getJar(),
                getBasePackageForHandlers(), TLApplicationModule.class)
                .map(classes -> classes.stream().collect(Collectors.groupingBy(groupingFunction, Collectors.toList())))
                .doOnError(err -> baseLogger.error("Encountered issues while scanning for modules", err))
                .onErrorReturnItem(Maps.newHashMap());
    }

    private Single<Map<Class, List<Class>>> findTLHandlerClasses(ModuleContext moduleContext,
                                                                 AnnotationProcessor annotationProcessor) {
        Function<Class, Class> groupingFunction = handlerClass -> {
            if (TLEventHandlerReactive.class.isAssignableFrom(handlerClass)) {
                return LegacyApplicationVerticleDelegate.class;
            }
            if (TLEventHandler.class.isAssignableFrom(handlerClass)) {
                return LegacyApplicationVerticleDelegate.class;
            }
            if (DnpEventHandler.class.isAssignableFrom(handlerClass)) {
                return DnpApplicationVerticleDelegate.class;
            }
            if (DnpEventHandlerRx.class.isAssignableFrom(handlerClass)) {
                return DnpApplicationVerticleDelegateRx.class;
            }
            baseLogger.error(handlerClass.getName() + " class does not extend any supported handlers");
            return Void.class;
        };
        baseLogger.debug("Scanning for handlers");
        return annotationProcessor.findAnnotatedClasses(moduleContext.getJar(),
                getBasePackageForHandlers(), TLHandler.class)
                .map(classes -> classes.stream().collect(Collectors.groupingBy(groupingFunction, Collectors.toList())))
                .doOnError(err -> baseLogger.error("Encountered issues while scanning for handlers", err))
                .onErrorReturnItem(Maps.newHashMap());
    }


    /**
     * Scan to get all the message handler classes
     *
     * @param moduleContext       the context for the module
     * @param annotationProcessor annotation scanner
     * @return map of message handler classes that grouped by different type of InternalDelegate
     */
    private Single<Map<Class, List<Class>>> findTLMessageHandler(ModuleContext moduleContext,
                                                                 AnnotationProcessor annotationProcessor) {

        Function<Class, Class> groupingFunction = messageHandlerClass -> {
            if (TLDeciderMessageHandler.class.isAssignableFrom(messageHandlerClass)
                    || TLActivityMessageHandler.class.isAssignableFrom(messageHandlerClass)
                    || TLNotificationMessageHandler.class.isAssignableFrom(messageHandlerClass)) {
                return DnpApplicationVerticleDelegate.class;
            }
            if (TLDeciderMessageHandlerRx.class.isAssignableFrom(messageHandlerClass)
                    || TLActivityMessageHandlerRx.class.isAssignableFrom(messageHandlerClass)
                    || TLNotificationMessageHandlerRx.class.isAssignableFrom(messageHandlerClass)) {
                return DnpApplicationVerticleDelegateRx.class;
            }
            baseLogger.error(messageHandlerClass.getName() + " class does not extend any supported message handlers");
            return Void.class;
        };

        baseLogger.debug("Scanning for message handlers");
        return annotationProcessor.findAnnotatedClasses(moduleContext.getJar(),
                getBasePackageForHandlers(), TLMessageHandler.class)
                .map(classes -> classes.stream().collect(Collectors.groupingBy(groupingFunction, Collectors.toList())))
                .doOnError(err -> baseLogger.error("Encountered issues while scanning for message handlers", err))
                .onErrorReturnItem(Maps.newHashMap());
    }

    private Single<Map<Class, CommonEventHandlerHelper>> buildConditionMap(
            ModuleContext moduleContext, AnnotationProcessor annotationProcessor) {
        return annotationProcessor.findAnnotatedClasses(moduleContext.getJar(),
                getBasePackageForHandlers(), TLConditionHandler.class)
                .map(classes -> classes.stream()
                        .collect(Collectors.toMap(condition -> AnnotationProcessor
                                        .getAnnotation(condition, TLConditionHandler.class)
                                        .map(handler -> new ConditionKey(handler.fromState(),
                                                handler.toState(), handler.objectSchema())).get(),
                                condition -> Try.of(() -> condition.getDeclaredConstructor().newInstance())
                                        .getOrElseGet(ex -> new Object()))))
                .doOnError(err -> baseLogger.error("Encountered issues while scanning for Conditions", err))
                .onErrorReturnItem(Maps.newHashMap())
                .map(conditionMap -> new CommonEventHandlerHelper(conditionMap))
                .map(commonHelper -> Map.of(DnpApplicationVerticleDelegateRx.class, commonHelper));
    }

    /**
     * Note that at the moment only the legacy delegate can initialize the PolicyLoader
     * since it relies on the legacy context
     */
    private Completable initializePolicyClient() {
        if (legacyDelegate.initialSettings.getEnableAuthz()) {
            return Objects.requireNonNull(TLPolicyLoader.getTlPolicyLoader())
                    .startPolicyLoading(legacyDelegate.startupContext);
        } else {
            return Completable.complete();
        }
    }

    private Completable loadAuthzSecretKeyFromVault() {
        if (!propertiesUtils.skipVaultInit()) {
            VaultKeyLoader vaultKeyLoader =
                    VaultKeyLoader.getInstance().setDefaultContext(legacyDelegate.startupContext);
            return Completable.fromSingle(vaultKeyLoader.loadSecretFromVault(legacyDelegate.startupContext));
        } else {
            return Completable.complete();
        }
    }

    private Completable startHealthChecks() {
        ApplicationHealthCheck.init(getVertx(), 1000L);
        if (EnvironmentUtils.isWvEnabled()) {
            ApplicationHealthCheck.register(new TldbHealthCheck(getVertx(), baseLogger));
        }
        return Completable.complete();
    }

    abstract static class InternalDelegate {
        final TLApplicationVerticle parent;
        final ContextLogger defaultLogger;
        InitialSettings initialSettings;

        InternalDelegate(TLApplicationVerticle parent) {
            LogLicensePlate logLicensePlate = new LogLicensePlate(parent.baseLogger.getLicensePlate());

            this.parent = parent;
            this.defaultLogger = Utils.createLogger(
                    Utils.STARTUP_DATASPACE, Utils.STARTUP_EVENTNAME, Utils.STARTUP_OWNERID,
                    this.getClass(), logLicensePlate.generateChildLicensePlate(), parent.moduleContext);
        }

        abstract Completable registerHandlersAndAppModules(ModuleContext moduleContext,
                                                           ScanResultHelper scanResultHelper);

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

        Single<ModuleContext> getModuleContext() {
            return Single.just(parent.moduleContext);
        }

        /**
         * A helper class to carry different types of scanned classes
         */
        static class ScanResultHelper {
            Map<Class, List<Class>> eventHandlersMap;
            Map<Class, List<Class>> messageHandlersMap;
            Map<Class, List<Class>> modulesMap;
            Map<Class, CommonEventHandlerHelper> commonHandlerInfo;

            public ScanResultHelper withEventHandlersMap(Map<Class, List<Class>> eventHandlersMap) {
                this.eventHandlersMap = eventHandlersMap;
                return this;
            }

            public ScanResultHelper withMessageHandlersMap(Map<Class, List<Class>> messageHandlersMap) {
                this.messageHandlersMap = messageHandlersMap;
                return this;
            }

            public ScanResultHelper withModulesMap(Map<Class, List<Class>> modulesMap) {
                this.modulesMap = modulesMap;
                return this;
            }

            public ScanResultHelper withCommonHandlerInfo(Map<Class, CommonEventHandlerHelper> conditionsMap) {
                this.commonHandlerInfo = conditionsMap;
                return this;
            }

            public Map<Class, List<Class>> getEventHandlersMap() {
                return eventHandlersMap;
            }

            public Map<Class, List<Class>> getMessageHandlersMap() {
                return messageHandlersMap;
            }

            public Map<Class, List<Class>> getModulesMap() {
                return modulesMap;
            }

            public Map<Class, CommonEventHandlerHelper> getCommonHandlerInfo() {
                return commonHandlerInfo;
            }
        }

        /**
         * Method to register consumers
         */
        Completable registerConsumers(ModuleContext moduleContext, ScanResultHelper scanResultHelper) {

            defaultLogger.info("IS DEBUG ENABLED {}, IS INFO ENABLED {}, IS ERROR ENABLED {}, IS WARN ENABLED {},"
                            + " IS TRACE ENABLED {} ", parent.baseLogger.isDebugEnabled(),
                    parent.baseLogger.isInfoEnabled(), parent.baseLogger.isErrorEnabled(),
                    parent.baseLogger.isWarnEnabled(), parent.baseLogger.isTraceEnabled());

            return Try.run(() -> {
                initialSettings = new InitialSettings(moduleContext.getConfigMap(), moduleContext);
                if (Objects.isNull(initialSettings.getInternalHeader())) {
                    defaultLogger.error("Failed to create internal header, "
                                    + "missing required configuration settings.  Config={}",
                            Json.encode(moduleContext.getConfigMap()));
                    throw new IllegalArgumentException("Failed to create internal header");
                }
            })
                    .onFailure(err -> defaultLogger.error("Error While generating initial settings for module", err))
                    .andThen(() -> {
                        if (parent.getBasePackageForEvents().length() == 0
                                && (moduleContext.getJar() == null
                                && moduleContext.getDeployedAt() == null)) {
                            // Local mode doesn't have jar file, so it shouldn't fail
                            if (!parent.isLocal) {
                                throw new IllegalStateException("Jar must be configured: jar is null"
                                        + " and deployedAt is null");
                            }
                        }
                    })
                    .toMaybe()
                    .ignoreElement()
                    .andThen(this.registerHandlersAndAppModules(moduleContext, scanResultHelper));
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