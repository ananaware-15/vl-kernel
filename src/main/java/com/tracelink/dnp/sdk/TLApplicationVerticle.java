package com.tracelink.dnp.sdk;

import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.ApplicationModule;
import com.tracelink.dnp.api.TLEventHandler;
import com.tracelink.dnp.api.TLEventHandlerReactive;
import com.tracelink.dnp.api.annotation.TLApplicationModule;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.AWSClient;
import com.tracelink.dnp.api.context.Clients;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.database.Database;
import com.tracelink.dnp.api.database.context.ReadContext;
import com.tracelink.dnp.api.database.context.WriteContext;
import com.tracelink.dnp.api.database.request.WriteOptions;
import com.tracelink.dnp.api.database.result.ReadResult;
import com.tracelink.dnp.api.database.result.ReadResultEntry;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.awsclient.TLAwsRegistry;
import com.tracelink.dnp.sdk.context.DefaultClients;
import com.tracelink.dnp.sdk.context.DefaultContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleSeedData;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.events.TLEventProcessor;
import com.tracelink.dnp.sdk.events.client.TLEventClient;
import com.tracelink.dnp.sdk.events.impl.EventHandlerData;
import com.tracelink.dnp.sdk.events.impl.EventHandlerData.EventHandlerDataBuilder;
import com.tracelink.dnp.sdk.models.ApplicationModuleData;
import com.tracelink.dnp.sdk.models.ApplicationModuleData.ApplicationModuleDataBuilder;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupRegistry;
import com.tracelink.dnp.sdk.utils.InitialSettings;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.common.model.tcp.DbConfig;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.core.eventbus.MessageConsumer;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.io.InputStream;
import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.ModuleContext.getModuleContext;
import static java.lang.String.format;

public class TLApplicationVerticle extends TLBaseVerticle {
    public static final String SCHEMAS_DIR_TYPES = "/schemas/types";
    public static final String SCHEMAS_DIR_RELATIONSHIPS = "/schemas/relationships";
    public static final String SCHEMAS_DIR_EVENTS = "/schemas/events";
    public static final String EVENTS_KEY = "events";
    public static final String TYPES_KEY = "types";
    public static final String RELATIONSHIPS_KEY = "relationships";
    public static final String LOCAL_CONFIG_NAME = "localConfig.json";
    public static final List<String> SCHEMA_DIRS = Lists.newArrayList(SCHEMAS_DIR_TYPES,
            SCHEMAS_DIR_RELATIONSHIPS, SCHEMAS_DIR_EVENTS);

    private Logger logger = LoggerFactory.getLogger(TLApplicationVerticle.class);
    private List<EventHandlerData> eventHandlers = Lists.newArrayList();
    private List<ApplicationModuleData> applicationModules = Lists.newArrayList();
    private SchemasRepo schemasRepo = SchemasRepo.getInstance();
    private Context startupContext;
    private List<TLEventProcessor> processorList = new ArrayList<>();
    private InitialSettings initialSettings;

    private List<String> applicationPolicies = new ArrayList<>();

    @Override
    protected String getVerticleName() {
        return this.getClass().getName();
    }

    private Single<Context> createContext() {

        return Single.fromCallable(() ->
                new TLEventClient(vertx, PrefixLookupRegistry.getPrefixLookupManager(),
                        initialSettings.getInternalHeader()))
                .doOnError(ex -> logger.error("Failed to create TLEventClient", ex))
                .flatMap(tlEventClient -> TLAwsRegistry.getClient()
                        .flatMap(tlAwsClient -> loadSeedDataWithoutRetry(tlAwsClient)
                                .andThen(Single.defer(() -> Single.fromCallable(() ->
                                        DefaultClients.builder()
                                                .withEvents(tlEventClient)
                                                .withAWSClient(tlAwsClient)
                                                .withDatabase(initialSettings.getInitialDatabase())
                                                .build())
                                        .flatMap(this::getDefaultContext)))));
    }

    private Single<Context> getDefaultContext(Clients clients) {
        return Single.fromCallable(() -> DefaultContext.builder()
                .withClients(clients)
                .withConfiguration(initialSettings.getModuleConfigMap())
                .withEventHeaders(initialSettings.getInternalHeader())
                .build())
                .cast(Context.class);
    }

    private Completable loadSeedDataWithRetry(AWSClient awsClient) {
        // load seed data
        // also works for local mode if have valid local config
        if (!Strings.isNullOrEmpty(initialSettings.getS3bucket())
                && !Strings.isNullOrEmpty(initialSettings.getSeedFilePath())) {
            // Will retry if any error happens during loading seed file
            logger.info("Trying to load the seed data ...");
            return loadSeedData(awsClient)
                    .doOnComplete(() -> logger.info("successfully loaded the seed data"))
                    .onErrorResumeNext(error -> {
                        logger.error("failed to load seed data, will retry...", error);
                        return Completable.timer(3000, TimeUnit.MILLISECONDS)
                                .andThen(loadSeedDataWithRetry(awsClient));
                    });
        } else {
            logger.warn("no seed file to load, just go ahead...");
        }
        return Completable.complete();
    }

    private Completable loadSeedDataWithoutRetry(AWSClient awsClient) {
        // load seed data
        // also works for local mode if have valid local config
        if (!Strings.isNullOrEmpty(initialSettings.getS3bucket())
                && !Strings.isNullOrEmpty(initialSettings.getSeedFilePath())) {
            // Will retry if any error happens during loading seed file
            logger.info("Trying to load the seed data ...");
            return loadSeedData(awsClient);
        } else {
            logger.warn("no seed file to load, just go ahead...");
        }

        return Completable.complete();
    }

    private Completable generateInitialSettings() {
        return getModuleContext()
                .flatMapCompletable(moduleContext ->
                        Single.fromCallable(() -> new InitialSettings(config, vertx, moduleContext))
                                .doOnError(ex -> logger.error("Failed to create initial settings for app", ex))
                                .doOnSuccess(is -> initialSettings = is)
                                .ignoreElement());
    }

    /**
     * Load seed data to WV, if module has defined a seed file
     *
     * @param awsClient - awsClient
     * @return Single BatchWriteResult
     */
    private Completable loadSeedData(AWSClient awsClient) {

        if (StringUtils.isEmpty(initialSettings.getS3bucket())
                || StringUtils.isEmpty(initialSettings.getSeedFilePath())) {
            // log an error if there is no seed info
            return Completable.error(
                    new IllegalArgumentException("no valid seed data to load, data or dataspace is empty?"))
                    .doOnError(ex -> logger.error(ex.getMessage()))
                    .onErrorComplete();
        }

        logger.info(format("Have a seed file to load, s3 bucket: %s, file path: %s",
                initialSettings.getS3bucket(), initialSettings.getSeedFilePath()));
        return Maybe.fromCallable(awsClient::s3ClientRx)
                .doOnError(error -> logger.error("Failed to get s3Client: " + error.getMessage()))
                .flatMap(s3Client -> s3Client.getObject(initialSettings.getS3bucket(),
                        initialSettings.getSeedFilePath()))
                .map(String::new)
                .doOnSuccess(seedStr -> logger.info(format("got seed data [%s bytes] from s3",
                        seedStr.getBytes().length)))
                .flatMap(seedData -> Json.decodeValue(seedData, ModuleSeedData.class)
                        .map(Maybe::just)
                        .getOrElseGet(Maybe::error))
                .filter(moduleSeedData -> !Strings.isNullOrEmpty(moduleSeedData.getDataspace()))
                .filter(moduleSeedData -> moduleSeedData.getSeedData() != null
                        && !moduleSeedData.getSeedData().isEmpty())
                .switchIfEmpty(Single.error(
                        new IllegalArgumentException("no valid seed data to load, data or dataspace is empty?")))
                .flatMapCompletable(this::saveModuleSaveDataToWv)
                .doOnError(ex -> logger.error("Failed to load seed data: ", ex))
                .doOnComplete(() -> logger.debug("Successfully loaded the seed data"))
                .onErrorComplete();

    }

    /**
     * Rx method to start ApplicationVerticle
     *
     * @return Completable
     */
    @Override
    protected Completable onStartup() {

        var context = createContext();
        if (applicationModules.size() > 0) {
            return context
                    .doOnSuccess(context1 -> startupContext = context1)
                    .doOnSuccess(ign -> logger.info("Successfully built startup context"))
                    .doOnError(ex -> logger.error("Some errors encountered while building the context", ex))
                    .flatMapCompletable(startupContext -> Observable.fromIterable(applicationModules)
                            .switchIfEmpty(Observable.empty())
                            .doOnNext(applicationModuleData -> logger.info("Starting {}:",
                                    applicationModuleData.toString()))
                            .map(ApplicationModuleData::applicationModule)
                            .flatMapCompletable(applicationModule -> RxUtils.rxBlocking(() ->
                                    applicationModule.onStart(startupContext), threadPool))
                            .doOnError(ex -> logger.error("Failed to start application module", ex)))
                    .doOnComplete(() -> {
                        logger.info("Successfully started all application modules");
                        if (true) {
                            TLPolicyLoader
                                    .init(startupContext,
                                            vertx,
                                            8181, eventHandlers);
//                                      .startPeriodicLoading(initialSettings.getPolicyLoaderIntervalMs());
                            logger.info("Successfully started periodic policy loading from policy loader");
                        }
                    });
        } else {
            return context
                    .ignoreElement()
                    .doOnComplete(() -> logger.warn("No application modules to start !!"));
        }
    }

    /**
     * Rx method to stop the ApplicationVerticle
     *
     * @return Completable
     */
    @Override
    protected Completable onStop() {

        if (applicationModules.size() > 0 && startupContext != null) {
            return Observable.fromIterable(applicationModules)
                    .doOnNext(applicationModuleData -> logger.info("Stopping {}",
                            applicationModuleData.toString()))
                    .map(ApplicationModuleData::applicationModule)
                    .flatMapCompletable(m -> stopModule(m, startupContext))
                    .doOnError(ex -> logger.error("Failed to stop application modules: ", ex))
                    .doOnComplete(() -> logger.info("Successfully stopped all application modules"));
        }
        // shutdown the thread pool executor
        return Completable.complete()
                .doOnComplete(() -> logger.info("No application modules found to stop"));
    }

    private Completable stopModule(ApplicationModule module, Context stopContext) {
        return RxUtils.rxBlocking(() -> module.onFinish(stopContext), threadPool);
    }

    /**
     * Rx method to unregister services
     *
     * @return Completable
     */
    @Override
    public Completable rxUnRegisterConsumers() {
        /*
         * Remove the WorldviewClient from WorldviewClientCache and
         * remove the schemas of this app from schemaRepo
         * so that when the updated application is deployed,
         * the updated schemas will be eager-loaded again.
         */

        return getModuleContext()
                .doOnSuccess(ign -> logger.info("Shutting down app, releasing resources ... "))
                .flatMapCompletable(moduleContext -> {
                    if (schemasRepo != null) {
                        return schemasRepo.removeSchemasForApp(moduleContext.getAppName())
                                .onErrorComplete();
                    } else {
                        logger.info("No schemas available to be removed from app");
                        return Completable.complete();
                    }
                })
                .doOnError(ex -> logger.error("Failed to remove Schema for app", ex))
                .onErrorComplete()
                .andThen(Completable.defer(() -> getModuleContext()
                        .flatMapCompletable(moduleContext ->
                                Completable.fromAction(() -> WorldviewClientsCache
                                        .getInstance()
                                        .removeWvClientsForApp(moduleContext.getAppName()).get())
                                        .doOnError(ex ->
                                                logger.error("Failed to remove WVClients for app", ex))
                                        .doOnComplete(() -> logger.debug("Successfully removed WVClients for app")))
                        .onErrorComplete()))
                .andThen(Completable.defer(() -> Completable.fromAction(() -> eventHandlers
                        .forEach(handler -> {
                            logger.debug("Unregistering handler: " + handler.toString());
                            handler.eventBusHandler().unregister();
                        }))
                        .doOnComplete(() -> logger.debug("Successfully unregistered event handlers"))
                        .doOnError(ex -> logger.error("Failed to unregister event handlers", ex)))
                        .onErrorComplete())
                .andThen(Completable.defer(() -> Observable.fromIterable(processorList)
                        .flatMapCompletable(TLEventProcessor::unregister)
                        .doOnComplete(() -> logger.debug("Successfully unregistered event processors"))
                        .doOnError(ex -> logger.error("Failed to unregister event processors", ex)))
                        .onErrorComplete());
    }

    @Override
    public void registerConsumers() {
        getModuleContext()
                .onErrorResumeNext(ex ->
                        Single.error(new IllegalStateException("Fail to get Module Context object")))
                .flatMap(moduleContext -> this.generateInitialSettings()
                        .andThen(Single.just(moduleContext)))
                .flatMap(moduleContext -> {
                    if (getBasePackageForEvents().length() == 0
                            && (moduleContext.getJar() == null && moduleContext.getDeployedAt() == null)) {

                        // Local mode doesn't have jar file, so it shouldn't fail
                        if (!isLocal) {
                            return Single.error(new IllegalStateException("Jar must be configured: jar "
                                    + "is null and deployedAt is null"));
                        }
                    }
                    return Single.just(moduleContext);
                })
                .doOnSuccess(moduleContext -> {
                    if (!disableRouting) {
                        logger.info("Routing is disabled, prefix is: " + moduleContext.getPrefix());
                    }
                })
                .flatMapCompletable(this::createAnnotationProcessorAndRegisterEventsAndAppModules)
                .subscribe();
    }

    private Completable createAnnotationProcessorAndRegisterEventsAndAppModules(ModuleContext moduleContext) {
        return Single.fromCallable(() -> new AnnotationProcessor(this.getClass().getClassLoader()))
                .doOnSuccess(annotationProcessor -> logger.debug("Created AnnotationProcessor"))
                .doOnSuccess(annotationProcessor -> annotationProcessor.setDeployedAt(moduleContext.getDeployedAt()))
                .doOnError(ex -> logger.error("Failed to create AnnotationProcessor: ", ex))
                .onErrorResumeNext(ex -> Single.error(new NullPointerException("Failed to create AnnotationProcessor")))
                // use that annotation processor to register event handlers
                .flatMap(annotationProcessor -> registerEventHandlers(annotationProcessor, moduleContext))
                // use that annotation processor to register application modules
                .flatMap(annotationProcessor -> registerApplicationModules(annotationProcessor, moduleContext))
                .ignoreElement()
                .doOnComplete(() -> {
                    logger.debug("Total Event Handlers registered: " + eventHandlers.size());
                    logger.debug("Total Application Modules registered: " + applicationModules.size());
                });
    }
    /**
     * Helper method to register event handlers
     *
     * @param annotationProcessor AnnotationProcessor
     * @return Single of AnnotationProcessor
     */

    private Single<AnnotationProcessor> registerEventHandlers(AnnotationProcessor annotationProcessor,
                                                              ModuleContext moduleContext) {
        return annotationProcessor.findAnnotatedClasses(moduleContext.getJar(),
                getBasePackageForEvents(), TLHandler.class)
                .onErrorReturnItem(Lists.newArrayList())
                .flatMapCompletable(listClasses -> Observable.fromIterable(listClasses)
                        .flatMapSingle(classHandler -> convertToHandlerData(classHandler, moduleContext,
                                annotationProcessor))
                        .doOnError(ex -> logger.error("Failed to build event handler data", ex.getCause()))
                        .flatMapCompletable(this::registerEvent)
                        // ignore the error if handlers fail to register
                        .onErrorComplete())
                .andThen(Single.just(annotationProcessor));
    }

    /**
     * Helper function to load Application Modules
     *
     * @param annotationProcessor AnnotationProcessor
     * @return Single of AnnotationProcessor
     */
    private Single<AnnotationProcessor> registerApplicationModules(AnnotationProcessor annotationProcessor,
                                                                   ModuleContext moduleContext) {
        return annotationProcessor.findAnnotatedClasses(moduleContext.getJar(),
                getBasePackageForHandlers(), TLApplicationModule.class)
                .onErrorReturnItem(Lists.newArrayList())
                .flatMapCompletable(listClasses -> Observable.fromIterable(listClasses)
                        .flatMapCompletable(classHandler -> convertToAppModule(classHandler)
                                .doOnError(ex ->
                                        logger.error("Failed to build application module data", ex.getCause()))
                                .doOnSuccess(evt -> logger.info("Application Module found: " + evt))
                                .flatMapCompletable(ign -> loadSchemasToCacheRepo(moduleContext, classHandler)
                                        .doOnComplete(() -> logger.info("Finished loading schemas to cache repos"))
                                        .doOnError(ex -> logger.error("Failed to load schemas to cache", ex)))
                                // ignore the error if modules fails to register or fail to load schemas, move to next
                                .onErrorComplete()))
                .andThen(Single.just(annotationProcessor));
    }


    private Completable registerEvent(EventHandlerData handlerData) {
        return TLEventProcessor.builder()
                .withVertx(vertx)
                .withEventHandlerData(handlerData)
                .withModuleConfigMap(initialSettings.getModuleConfigMap())
                .withThreadPool(threadPool)
                .build()
                .doOnError(ex -> logger.error("failed to generate TLEventProcessor: ", ex))
                .doOnSuccess(processor -> processorList.add(processor))
                .flatMap(processor -> processor.register())
                .doOnError(ex -> logger.error("failed to register event handler, error: ", ex))
                .doOnSuccess(eventBusHandler ->
                        handlerData.setEventBusHandler((MessageConsumer<String>) eventBusHandler))
                .ignoreElement()
                // ignore error if handler fails to register, we want to keep proceeding
                .onErrorComplete();
    }

    private Single<EventHandlerDataBuilder> createHandler(Class handler, EventHandlerDataBuilder builder) {

//          TODO: This does not propagate the exception
//        final Try<Object> instance = Try.of(() -> handler.getDeclaredConstructor().newInstance())
//                .orElse( () -> { throw new IllegalArgumentException("The class "
//                        + handler.getSimpleName()
//                        + " is not a valid event handler");
//                });
//
        return Single.fromCallable(() -> handler.getDeclaredConstructor().newInstance())
                .onErrorResumeNext(ex -> Single.error(new IllegalArgumentException("The class "
                        + handler.getSimpleName() + " is not a valid event handler")))
                .flatMap(instance -> {
                    if (instance instanceof TLEventHandlerReactive) {
                        return Single.fromCallable(() ->
                                builder.withReactiveInstance((TLEventHandlerReactive) instance));
                    } else if (instance instanceof TLEventHandler) {
                        return Single.fromCallable(() -> builder.withSyncInstance((TLEventHandler) instance));
                    } else {
                        return Single.error(new IllegalArgumentException("The class "
                                + handler.getSimpleName() + " is not a valid event handler"));
                    }
                })
                .onErrorResumeNext(ex -> Single.error(new IllegalArgumentException("Error creating handler: ", ex)));
    }

    private Single<ApplicationModuleDataBuilder> createApplicationModule(Class clazz,
                                                                         ApplicationModuleDataBuilder builder) {

        return Single.fromCallable(() -> clazz.getDeclaredConstructor().newInstance())
                .onErrorResumeNext(ex -> Single.error(new IllegalArgumentException("The class "
                        + clazz.getSimpleName() + " is not a valid application module")))
                .flatMap(instance -> {
                    if (instance instanceof ApplicationModule) {
                        return Single.fromCallable(() -> builder.withApplicationModule((ApplicationModule) instance));
                    } else {
                        return Single.error(new IllegalArgumentException("The class "
                                + clazz.getSimpleName() + " is not a valid app module"
                        ));
                    }
                });
    }

    private Single<EventHandlerDataBuilder> getInputEventFromAnnotation(Class handler, EventHandlerDataBuilder builder,
                                                                        AnnotationProcessor annotationProcessor) {
        return Single.just(annotationProcessor)
                .flatMap(ap -> ap.getAnnotation(handler, TLHandler.class)
                        .map(Single::just)
                        .getOrElseGet(Single::error))
                .map(annotation -> builder.withInputEvent(annotation.input()).withPolices(annotation.policies()));
    }

    private Single<EventHandlerData> convertToHandlerData(Class classHandler, ModuleContext moduleContext,
                                                          AnnotationProcessor annotationProcessor) {

        return Single.fromCallable(EventHandlerData::builder)
                .flatMap(builder -> createHandler(classHandler, builder)
                        .flatMap(eventHandlerDataBuilder ->
                                getInputEventFromAnnotation(classHandler, eventHandlerDataBuilder, annotationProcessor))
                        .map(b -> b.withModuleContext(moduleContext))
                        .map(b -> b.withHandler(classHandler))
                        .flatMap(eventHandlerDataBuilder -> Single.fromCallable(eventHandlerDataBuilder::build))
                        .doOnSuccess(data -> eventHandlers.add(data)));
    }

    private Single<ApplicationModuleData> convertToAppModule(Class clazz) {

        return Single.fromCallable(ApplicationModuleData::builder)
                .flatMap(builder -> createApplicationModule(clazz, builder))
                .map(b -> b.withClazz(clazz))
                .flatMap(applicationModuleDataBuilder -> Single.fromCallable(applicationModuleDataBuilder::build))
                .doOnSuccess(data -> applicationModules.add(data));
    }

    protected String getBasePackageForEvents() {
        return "";
    }

    protected String getBasePackageForHandlers() {
        return "";
    }

    /**
     * Save seed data to WV
     *
     * @param moduleSeedData ModuleSeedData
     * @return Completable
     */
    private Completable saveModuleSaveDataToWv(ModuleSeedData moduleSeedData) {
        String appName = config.getString("appName");
        String dataspace = moduleSeedData.getDataspace();
        String dbName = String.format("%s-%s-db", appName, dataspace);
        DbConfig dbConfig = DbConfig.DbConfigBuilder.newInstance()
                .setAppName(appName)
                .setDbName(dbName)
                .setDataspace(dataspace)
                .build();
        return Single.just(WorldviewClientsCache.getInstance())
                .flatMap(worldviewClientsCache -> worldviewClientsCache.getWvClient(dbConfig)
                        .map(Single::just)
                        .getOrElseGet(Single::error))
                .flatMapCompletable(wvclient -> {
                    // If have seed data to load, make that wv client
                    // can be accessible from Application Module to use the seed data
                    initialSettings.setInitialDatabase(wvclient);
                    return getValidDataEntryFromSeedData(moduleSeedData)
                            .flatMapCompletable(dataEntries -> {
                                WriteContext writeContext = WriteContext.builder().build();
                                // Batch write to WV and skip the version check for loading the seed data
                                return saveRecordsToWv(wvclient, dataEntries, writeContext);
                            });
                });
    }

    /**
     * Method to fetch records to be written to wv from seed data
     *
     * @param moduleSeedData ModuleSeedData
     * @return Single of List of string
     */
    private Single<List<String>> getValidDataEntryFromSeedData(ModuleSeedData moduleSeedData) {
        return Single.just(moduleSeedData)
                .onErrorResumeNext(ign -> Single.error(new NullPointerException("Found null Seed Data")))
                .flatMap(moduleSeedD -> Observable.fromIterable(moduleSeedD.getSeedData())
                        .map(ModuleSeedData.SeedDataEntry::getData)
                        .filter(StringUtils::isNotEmpty)
                        .map(rawRecord -> rawRecord.replace("\\", ""))
                        .doOnNext(record -> logger.debug(format("valid record that will write to wv, record is: %s",
                                record)))
                        .toList());
    }

    /**
     * Save records to WV
     *
     * @param wvclient     wv client
     * @param dataEntries  data to be written
     * @param writeContext context
     * @return Completable
     */
    private Completable saveRecordsToWv(Database wvclient, List<String> dataEntries,
                                        WriteContext writeContext) {
        WriteOptions options = new WriteOptions();
        options.setSkipVerChk(true);

        return getExistingRecords(wvclient, dataEntries)
                .map(existingIds -> dataEntries.stream()
                        .filter(entry -> shouldWriteSeed(existingIds, entry))
                        .collect(Collectors.toList()))
                .doOnSuccess(seedData -> logger.info(format("Saving %d entries to WV", seedData.size())))
                .filter(seedData -> seedData.size() > 0)
                .map(seedData -> wvclient.createWriteBatch().create(seedData, options))
                .filter(Try::isSuccess)
                .map(Try::get)
                .flatMap(batch -> Maybe.fromSingle((wvclient.batchWrite(batch, writeContext))))
                .map(writeResult -> {
                    if (writeResult.isSuccess()) {
                        logger.info("Successfully batch write seed data records to wv");
                    } else {
                        String errMsg = "Fail to save seed data records to WV";
                        logger.error(errMsg, writeResult.getCause());
                    }
                    return "";
                })
                .ignoreElement();
    }

    private Maybe<List<String>> getExistingRecords(Database wvclient, List<String> dataEntries) {
        var seedIds = dataEntries.stream()
                .map(entry -> Json.decodeValue(entry, Map.class))
                .filter(Try::isSuccess)
                .map(Try::get)
                .map(this::getPrimaryKey)
                .filter(Objects::nonNull)
                .collect(Collectors.toList());
        return wvclient.getMany(seedIds, ReadContext.builder().setKeyOnly(true).build())
                .filter(Try::isSuccess)
                .map(Try::get)
                .map(ReadResult::documents)
                .map(docs -> docs.stream()
                        .map(ReadResultEntry::primaryKey)
                        .filter(Optional::isPresent)
                        .map(Optional::get)
                        .map(pk -> pk.split("#")[1])
                        .collect(Collectors.toList())
                );
    }

    private Boolean shouldWriteSeed(List<String> ids, String json) {
        var entry = Json.decodeValue(json, Map.class).orElse(Maps.newHashMap());
        var id = (String) entry.getOrDefault("id", null);
        if (id != null && ids.contains(id)) {
            logger.info(format("Seed record [%s] exists in database, Skipping...", id));
            return false;
        }

        return true;
    }

    private String getPrimaryKey(Map<String, Object> entry) {
        var id = (String) entry.getOrDefault("id", null);
        var schemaId = (String) entry.getOrDefault("schemaId", null);
        if (id != null && schemaId != null) {
            return String.format("%s#%s", schemaId, id);
        }

        return null;
    }

    /**
     * Helper method to return list of file location containing schema for types and relationships
     *
     * @param appName      app name to filter on
     * @param classHandler module class
     * @return List of String
     */
    private Single<List<String>> listTypesRelationshipsAndEvents(String appName, Class<?> classHandler) {
        return Observable.fromIterable(SCHEMA_DIRS)
                // filter out empty and null directory locations
                .filter(StringUtils::isNotEmpty)
                .flatMapIterable(location -> {
                    InputStream resourceStream = classHandler.getResourceAsStream(location);
                    List<String> listOfSchemas = listSchemaDir(resourceStream, location, appName);
                    // close resource stream to prevent leak
                    if (Objects.nonNull(resourceStream)) {
                        resourceStream.close();
                    }
                    return listOfSchemas;
                })
                .toList();
    }

    private List<String> listSchemaDir(InputStream resourceStream, String location, String appName) {
        return Try.of(() -> IOUtils.readLines(resourceStream, Charset.defaultCharset()))
                .orElse(Lists.newArrayList())
                .stream()
                // filter on app name, to make the cache light weight
                .filter(str -> str.contains(appName))
                .map(str -> location + "/" + str)
                .collect(Collectors.toList());
    }

    /**
     * Method to load schemas from file locations to cache
     *
     * @param moduleContext ModuleContext used for getting app and module name
     * @param classHandler  Class used to load resources
     * @return Completable
     */
    private Completable loadSchemasToCacheRepo(ModuleContext moduleContext, Class<?> classHandler) {
        String appName = moduleContext.getAppName();
        String moduleName = moduleContext.getModuleName();
        logger.debug("Loading schemas in cache for validation, for app: " + appName + " and module:" + moduleName);
        return listTypesRelationshipsAndEvents(appName, classHandler)
                .flatMapCompletable(listOfRelationshipsAndEvents ->
                        Observable.fromIterable(listOfRelationshipsAndEvents)
                                .flatMapSingle(fileLocation -> retrieveSchema(fileLocation, classHandler)
                                        .map(schema -> {
                                            // saving folder name and event name as key
                                            // eg events/something.json.v1, types/something.json.v2
                                            String[] locationArray = fileLocation.split("/");
                                            int length = locationArray.length;
                                            String key = locationArray[length - 2] + "/" + locationArray[length - 1];
                                            return Pair.of(key, schema);
                                        }))
                                .toMap(Pair::getLeft, Pair::getRight)
                                .flatMapCompletable(mapOfTypesAndSchema ->
                                        schemasRepo.appendSchemasForApp(appName, mapOfTypesAndSchema)))
                .doOnComplete(() -> loadSchemasLogs(appName, moduleName));
    }

    /**
     * Helper method to retrieve schema from file location
     *
     * @param fileLocation File location for retrieving schema
     * @param classHandler Module class to load the schema from
     * @return Try of String
     */
    private Single<String> retrieveSchema(String fileLocation, Class<?> classHandler) {
        logger.debug("Loading schema: " + fileLocation + " for module: " + classHandler.getName());
        return Single.fromCallable(() -> ResourceUtils.loadResource(fileLocation, classHandler))
                .doOnError(ex -> logger.error("Failed to load schema from: " + fileLocation, ex));
    }

    /**
     * Helper method to print our schemas loaded by app
     *
     * @param appName    appName
     * @param moduleName moduleName
     */
    private void loadSchemasLogs(String appName, String moduleName) {

        Map<String, String> schemasForApp = schemasRepo.getSchemasForApp(appName);

        logger.info(String.format("%s schemas loaded for app:%s from module:%s",
                schemasForApp.size(),
                appName,
                moduleName));

        logger.info("The schemas are listed below:");
        schemasForApp
                .forEach((eventName, schema) -> {
                    logger.info("Schema for: " + eventName);
                    logger.info(schema);
                });
        logger.info("Done listing all schemas");
    }

}
