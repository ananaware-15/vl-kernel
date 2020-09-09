package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.ApplicationModule;
import com.tracelink.dnp.api.TLEventHandler;
import com.tracelink.dnp.api.TLEventHandlerReactive;
import com.tracelink.dnp.api.annotation.TLApplicationModule;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.api.handlers.events.rx.DnpEventHandlerRx;
import com.tracelink.dnp.api.module.DnpApplicationModule;
import com.tracelink.dnp.api.module.rx.DnpApplicationModuleRx;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.authzclient.VaultKeyLoader;
import com.tracelink.dnp.sdk.authzclient.opa.OpaConfigurationConstants;
import com.tracelink.dnp.sdk.authzclient.opa.TLOpaClient;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.healthcheck.ApplicationHealthCheck;
import com.tracelink.dnp.sdk.healthcheck.TldbHealthCheck;
import com.tracelink.dnp.sdk.logging.LogLicensePlate;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.InitialSettings;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.sdk.utils.TestInjector;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.sdk.utils.VerticleHelper;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.json.Json;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.Charset;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;
import java.util.stream.Collectors;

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
    private final List<InternalDelegate> internalDelegates = Lists.newArrayList();
    protected VaultKeyLoader vaultKeyLoader = null;
    private TLOpaClient opaClient;
    private TLPolicyLoader policyLoader;

    @Override
    protected String getVerticleName() {
        return this.getClass().getName();
    }

    protected Vertx getRxVertx() {
        return vertx;
    }

    public VaultKeyLoader getVaultKeyLoader() {
        return vaultKeyLoader;
    }

    public TLOpaClient getOpaClient() {
        return opaClient;
    }

    public TLPolicyLoader getPolicyLoader() {
        return policyLoader;
    }

    /**
     * Rx method to start ApplicationVerticle
     *
     * @return Completable
     */
    @Override
    protected Completable onStartup() {

        return Observable.fromIterable(internalDelegates).flatMapCompletable(InternalDelegate::onStartup)
                .andThen(Completable.defer(this::initializePolicyClient))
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
    public Completable registerConsumers() {
        opaClient = new TLOpaClient(vertx);
        opaClient.init();

        return createDelegatesAndRegisterConsumers()
                .doOnError(err -> baseLogger.error("Failed to register handlers and modules", err))
                .andThen(Completable.fromAction(() -> new VerticleHelper(legacyDelegate.defaultLogger,
                        legacyDelegate.getVertex(),
                        legacyDelegate.initialSettings)));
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
        this.internalDelegates.add(legacyDelegate);
        this.internalDelegates.add(new DnpApplicationVerticleDelegate(this));
        this.internalDelegates.add(new DnpApplicationVerticleDelegateRx(this));

        if (Files.exists(Paths.get(JsUtils.JS_DIRECTORY))) {
            this.internalDelegates.add(new DnpApplicationVerticleDelegateJs(this));
        } else {
            baseLogger.info("The directory " + JsUtils.JS_DIRECTORY
                    + " does not exist. Therefore no JavaScript modules or handlers will be loaded.");
        }

        AnnotationProcessor annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader());
        annotationProcessor.setDeployedAt(moduleContext.getDeployedAt());
        Single<Map<Class, List<Class>>> handlersMap = findTLHandlerClasses(moduleContext, annotationProcessor);
        Single<Map<Class, List<Class>>> modulesMap = findTLApplicationModuleClasses(moduleContext, annotationProcessor);

        var processHandlersPipe = processHandlers(handlersMap, modulesMap).ignoreElement();

        var generateInitialSettings =
                modulesMap
                .flatMap(mmap -> loadSchemasForDelegates(mmap, internalDelegates))
                .flatMap(this::initializeDelegates);

        return generateInitialSettings
                    .flatMap(list -> legacyDelegate.createContext())
                    .doOnSuccess(context -> legacyDelegate.startupContext = context)
                    .flatMapCompletable(context -> loadAuthzSecretKeyFromVault())
                    .andThen(Completable.defer(this::createPolicyLoader))
                    .andThen(Completable.defer(() -> processHandlersPipe));
                
    }

    private Single<List<InternalDelegate>> registerDelegateConsumers(Map<Class, List<Class>> handlersMap,
            Map<Class, List<Class>> moduleMap) {
        var registerSingles = internalDelegates.stream()
                .map(delegate -> {
                    return delegate.registerConsumers(moduleContext,
                            handlersMap.getOrDefault(delegate.getClass(), Lists.newArrayList()),
                            moduleMap.getOrDefault(delegate.getClass(), Lists.newArrayList()))
                            .onErrorResumeNext(ex -> Completable.complete())
                            .toSingleDefault(delegate);
                })
                .collect(Collectors.toList());

        List<InternalDelegate> output = Lists.newArrayList();
        return Single.merge(registerSingles)
                .collect(() -> output, List::add);
    }

    private Single<List<InternalDelegate>> processHandlers(Single<Map<Class, List<Class>>> handlersMap,
            Single<Map<Class, List<Class>>> moduleMap) {
        var processAnnotations = Single.zip(handlersMap, moduleMap, Pair::of);

        return processAnnotations
                .flatMap(pair -> registerDelegateConsumers(pair.getLeft(), pair.getRight()));
    }

    private Single<List<InternalDelegate>> initializeDelegates(List<InternalDelegate> delegates) {
        var singleInit = delegates.stream()
                .map(delegate -> delegate.initialize(moduleContext).toSingleDefault(delegate))
                .collect(Collectors.toList());

        List<InternalDelegate> output = Lists.newArrayList();
        return Single.merge(singleInit)
                .collect(() -> output, List::add);
    }

    private Single<List<InternalDelegate>> loadSchemasForDelegates(Map<Class, List<Class>> moduleMap,
                List<InternalDelegate> delegates) {

        var singleLoads = delegates.stream().map(delegate -> {
            var moduleClasses = moduleMap.getOrDefault(delegate.getClass(), Lists.newArrayList());
            return delegate.loadAllSchemasToCacheRepo(moduleContext, moduleClasses, baseLogger)
                    .toSingleDefault(delegate);
        }).collect(Collectors.toList());

        List<InternalDelegate> output = Lists.newArrayList();
        return Single.merge(singleLoads)
                .collect(() -> output, List::add);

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
        return annotationProcessor.findAnnotatedClasses(vertx, moduleContext.getJar(),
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
        return annotationProcessor.findAnnotatedClasses(vertx, moduleContext.getJar(),
                getBasePackageForHandlers(), TLHandler.class)
                .map(classes -> classes.stream().collect(Collectors.groupingBy(groupingFunction, Collectors.toList())))
                .doOnError(err -> baseLogger.error("Encountered issues while scanning for handlers", err))
                .onErrorReturnItem(Maps.newHashMap());
    }

    private Completable createPolicyLoader() {
        ContextLogger policyLogger = Utils.createLogger(
                Utils.STARTUP_DATASPACE, "authorization-manager:policy", Utils.STARTUP_OWNERID,
                getClass(), null, moduleContext);

        this.policyLoader = TLPolicyLoader.create(vertx,
                OpaConfigurationConstants.OPA_CLIENT_PORT, moduleContext.getApplicationId(),
                legacyDelegate.initialSettings.getPolicyLoaderIntervalMs(),
                policyLogger, moduleContext.getAppName(), opaClient);

        return Completable.complete();
    }

    /**
     * Note that at the moment only the legacy delegate can initialize the PolicyLoader
     * since it relies on the legacy context
     */
    private Completable initializePolicyClient() {
        if (legacyDelegate.initialSettings.getEnableAuthz()) {
            return Objects.requireNonNull(policyLoader)
                    .startPolicyLoading(legacyDelegate.startupContext);
        } else {
            return Completable.complete();
        }
    }



    private Completable loadAuthzSecretKeyFromVault() {
        if (propertiesUtils.debugVaultInst()) {
            this.vaultKeyLoader = TestInjector.getVaultKeyLoader();
            return vaultKeyLoader.loadSecretFromVault()
                        .ignoreElement();
        } else if (!propertiesUtils.skipVaultInit()) {
            vaultKeyLoader = new VaultKeyLoader(vertx, legacyDelegate.startupContext);

            return vaultKeyLoader.initialize()
                        .flatMap(s -> vaultKeyLoader.loadSecretFromVault())
                        .ignoreElement();
        } else {
            vaultKeyLoader = new VaultKeyLoader(vertx, legacyDelegate.startupContext);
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

        abstract Completable registerEventsAndAppModules(ModuleContext moduleContext,
                                                         List<Class> handlersClasses,
                                                         List<Class> modulesClasses);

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

        Completable initialize(ModuleContext moduleContext) {
            return Try.of(() -> {
                initialSettings = new InitialSettings(moduleContext.getConfigMap(), moduleContext);
                if (Objects.isNull(initialSettings.getInternalHeader())) {
                    defaultLogger.error("Failed to create internal header, "
                                            + "missing required configuration settings.  Config={}",
                                Json.encode(moduleContext.getConfigMap()));
                    throw new IllegalArgumentException("Failed to create internal header");
                }
                return initialSettings;
            }).onFailure(err -> defaultLogger.error("Error While generating initial settings for module", err))
            .toSingle()
            .ignoreElement();
        }

        /**
         * Method to register consumers
         */
        Completable registerConsumers(ModuleContext moduleContext,
                                      List<Class> handlersClasses,
                                      List<Class> modulesClasses) {

            defaultLogger.info("IS DEBUG ENABLED {}, IS INFO ENABLED {}, IS ERROR ENABLED {}, IS WARN ENABLED {},"
                            + " IS TRACE ENABLED {} ", parent.baseLogger.isDebugEnabled(),
                    parent.baseLogger.isInfoEnabled(), parent.baseLogger.isErrorEnabled(),
                    parent.baseLogger.isWarnEnabled(), parent.baseLogger.isTraceEnabled());

            return Try.run(() -> {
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
            .andThen(Completable.defer(() ->
                        registerEventsAndAppModules(moduleContext, handlersClasses, modulesClasses)));
        }

        Completable loadAllSchemasToCacheRepo(ModuleContext moduleContext, List<Class> classes,
                    ContextLogger contextLogger) {
            return Observable.fromIterable(classes)
                        .flatMapCompletable(classHandler ->
                                    loadSchemasToCacheRepo(moduleContext, classHandler, contextLogger));
        }

        /**
         * Method to load schemas from file locations to cache
         *
         * @param moduleContext ModuleContext used for getting app and module name
         * @param classHandler  Class used to load resources
         * @return Completable
         */
        Completable loadSchemasToCacheRepo(ModuleContext moduleContext, Class<?> classHandler,
                                                  ContextLogger logger) {
            String appName = moduleContext.getAppName();
            String moduleName = moduleContext.getModuleName();
            var mapOfTypesAndSchema = listTypesRelationshipsAndEvents(classHandler)
                    .stream()
                    .map(filePath -> loadSchemaFile(filePath, classHandler))
                    .filter(Try::isSuccess)
                    .map(Try::get)
                    .collect(Collectors.toMap(Pair::getKey, Pair::getValue));


            return SchemasRepo.getInstance(parent.vertx, logger)
                        .appendSchemasForApp(appName, mapOfTypesAndSchema)
                        .doOnComplete(() -> {
                            logger.info("{} schemas loaded for app:{} from module:{}",
                                        mapOfTypesAndSchema.size(), appName, moduleName);
                            logger.info("The schemas are listed below:");
                            mapOfTypesAndSchema
                                        .forEach((eventName, schema) -> logger.info("Schema for: " + eventName));
                            logger.info("Done listing all schemas");
                        });
        }

        /**
         * Helper method to return list of file location containing schema for types and relationships
         *
         * @param classHandler module class
         * @return List of String
         */
        private List<String> listTypesRelationshipsAndEvents(Class<?> classHandler) {
            return SCHEMA_DIRS.stream()
                    // filter out empty and null directory locations
                    .filter(StringUtils::isNotEmpty)
                    .flatMap(location -> Try.of(() -> readSchemaDirectory(classHandler, location))
                                .getOrElseGet(e -> Lists.newArrayList())
                                .stream()
                    )
                    .collect(Collectors.toList());
        }

        private List<String> readSchemaDirectory(Class<?> classHandler, String location) throws IOException {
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
        }

        private Try<Pair<String, String>> loadSchemaFile(String filePath, Class<?> classHandler) {
            return Try.of(() -> ResourceUtils.loadResource(filePath, classHandler))
                        .map(schema -> {
                            // saving folder name and event name as key
                            // eg events/something.json.v1, types/something.json.v2
                            String[] locationArray = filePath.split("/");
                            int length = locationArray.length;
                            String key = locationArray[length - 2] + "/"
                                        + locationArray[length - 1];
                            return Pair.of(key, schema);
                        });

        }
    }
}
