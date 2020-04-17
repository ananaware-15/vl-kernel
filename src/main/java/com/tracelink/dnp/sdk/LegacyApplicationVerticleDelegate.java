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
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.api.database.Database;
import com.tracelink.dnp.api.database.context.ReadContext;
import com.tracelink.dnp.api.database.context.WriteContext;
import com.tracelink.dnp.api.database.request.WriteOptions;
import com.tracelink.dnp.api.database.result.ReadResult;
import com.tracelink.dnp.api.database.result.ReadResultEntry;
import com.tracelink.dnp.sdk.TLApplicationVerticle.InternalDelegate;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.authzclient.opa.OpaConfigurationConstants;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.context.DefaultClients;
import com.tracelink.dnp.sdk.context.DefaultContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleSeedData;
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.database.worldview.WorldviewDatabaseImpl;
import com.tracelink.dnp.sdk.events.TLEventProcessor;
import com.tracelink.dnp.sdk.events.impl.EventHandlerData;
import com.tracelink.dnp.sdk.events.impl.EventHandlerData.EventHandlerDataBuilder;
import com.tracelink.dnp.sdk.models.ApplicationModuleData;
import com.tracelink.dnp.sdk.models.ApplicationModuleData.ApplicationModuleDataBuilder;
import com.tracelink.dnp.sdk.smclient.SMClientManger;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sm.VaultClient;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.common.model.tcp.DbConfig;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.eventbus.MessageConsumer;
import org.apache.commons.lang3.StringUtils;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.ModuleContext.getModuleContext;
import static java.lang.String.format;

final class LegacyApplicationVerticleDelegate extends InternalDelegate {
    private List<EventHandlerData> eventHandlers = Lists.newArrayList();
    private List<ApplicationModuleData> applicationModules = Lists.newArrayList();
    private Context startupContext;
    private List<TLEventProcessor> processorList = new ArrayList<>();

    LegacyApplicationVerticleDelegate(TLApplicationVerticle parent) {
        super(parent);
        WorldviewClientsCache.getInstance().init(getVertex());
    }

    private Single<Context> createContext() {
        EventUtils eventUtils = new EventUtils(getVertex(), defaultLogger);
        return getModuleContext()
                .map(moduleContext -> getDatabase(moduleContext.getAppName(),
                        initialSettings.getInitialInternalDataSpace()))
                .toSingle()
                .flatMap(db -> {
                    var clients = eventUtils.createClients(initialSettings.getInternalHeader(), db, defaultLogger);
                    var context = getDefaultContext(clients);
                    return loadSeedDataWithRetry(clients.awsClient())
                            .toSingle(() -> context);
                });
    }

    private Context getDefaultContext(Clients clients) {
        return DefaultContext.builder()
                .withClients(clients)
                .withConfiguration(initialSettings.getModuleConfigMap())
                .withEventHeaders(initialSettings.getInternalHeader())
                .withLogger(defaultLogger)
                .withVertx(getVertex())
                .build();
    }

    private Database getDatabase(String appName, String dataspace) {
        if (!Strings.isNullOrEmpty(appName) && !Strings.isNullOrEmpty(dataspace)) {
            String dbName = String.format("%s-%s-db", appName, dataspace);
            DbConfig dbConfig = DbConfig.DbConfigBuilder.newInstance()
                    .setAppName(appName)
                    .setDbName(dbName)
                    .setDataspace(dataspace)
                    .build();
            return WorldviewClientsCache.getInstance()
                    .getWvClient(dbConfig)
                    .map(db -> ((WorldviewDatabaseImpl) db).withContextLogger(defaultLogger))
                    .getOrElseGet(error -> {
                        defaultLogger.error(format("fail to get wv client for %s", dbName), error);
                        return new WorldviewDatabaseImpl(getVertex())
                                .withContextLogger(defaultLogger);
                    });
        } else {
            return new WorldviewDatabaseImpl(getVertex())
                    .withContextLogger(defaultLogger);
        }
    }

    private Completable loadSeedDataWithRetry(AWSClient awsClient) {
        // load seed data
        // also works for local mode if have valid local config
        if (!Strings.isNullOrEmpty(initialSettings.getS3bucket())
                && !Strings.isNullOrEmpty(initialSettings.getSeedFilePath())) {
            // Will retry if any error happens during loading seed file
            return loadSeedData(awsClient)
                    .onErrorResumeNext(error -> {
                        return Completable.timer(3000, TimeUnit.MILLISECONDS)
                                .andThen(loadSeedDataWithRetry(awsClient));
                    });
        } else {
            defaultLogger.warn("no seed file to load, just go ahead...");
        }
        return Completable.complete();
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
                    .onErrorComplete();
        }

        return Maybe.fromCallable(awsClient::s3ClientRx)
                .flatMap(s3Client -> s3Client.getObject(initialSettings.getS3bucket(),
                        initialSettings.getSeedFilePath()))
                .map(String::new)
                .flatMap(seedData -> Json.decodeValue(seedData, ModuleSeedData.class)
                        .map(Maybe::just)
                        .getOrElseGet(Maybe::error))
                .filter(moduleSeedData -> !Strings.isNullOrEmpty(moduleSeedData.getDataspace()))
                .filter(moduleSeedData -> moduleSeedData.getSeedData() != null
                        && !moduleSeedData.getSeedData().isEmpty())
                .switchIfEmpty(Single.error(
                        new IllegalArgumentException("no valid seed data to load, data or dataspace is empty?")))
                .flatMapCompletable(this::saveModuleSaveDataToWv)
                .doOnError(ex -> defaultLogger.error("Failed to load seed data: ", ex))
                .doOnComplete(() -> defaultLogger.debug("Successfully loaded the seed data"))
                .onErrorComplete();

    }

    /**
     * Rx method to start ApplicationVerticle
     *
     * @return Completable
     */
    @Override
    public Completable onStartup() {
        var context = createContext();

        if (applicationModules.size() > 0) {
            return context
                    .doOnSuccess(context1 -> startupContext = context1)
                    .map(startupContext -> initialSecretClientRx(startupContext))
                    .flatMapCompletable(startupContext -> Observable.fromIterable(applicationModules)
                            .switchIfEmpty(Observable.empty())
                            .doOnNext(applicationModuleData -> defaultLogger.info("Starting {}:",
                                    applicationModuleData.toString()))
                            .map(ApplicationModuleData::applicationModule)
                            .flatMapCompletable(applicationModule -> RxUtils.rxBlocking(() ->
                                    applicationModule.onStart(startupContext), parent.threadPool))
                            .doOnError(ex -> defaultLogger.error("Failed to start application module", ex)))
                    .doOnComplete(() -> {
                        defaultLogger.info("Successfully started all application modules");
                    }).andThen(Completable.defer(this::initializePolicyCLient));
        } else {
            return context
                    .ignoreElement()
                    .doOnComplete(() -> defaultLogger.warn("No application modules to start !!"));
        }
    }

    private Context initialSecretClientRx(Context ctx) {
        var builder = DefaultClients.builder();
        var clients = ctx.client();
        String appName = Optional.ofNullable(ctx.configuration().get("applicationName"))
                .map(p -> p.toString()).orElse(null);
        SecretClientRx secretClientRx = null;
        if (!"environment-manager".equalsIgnoreCase(appName)) {
            // Env-Mgr will skip this step and use a different interface
            // because the init process here is supported by a running EM
            secretClientRx = new VaultClient(ctx);
            SMClientManger.setSecretClientRx(secretClientRx);
        }

        return getDefaultContext(builder
            .withAuthzClient(clients.authzClient())
            .withAWSClient(clients.awsClient())
            .withDatabase(clients.database())
            .withEvents(clients.events())
            .withSecretClientRx(secretClientRx)
            .build());
    }

    private Completable initializePolicyCLient() {
        if (initialSettings.getEnableAuthz()) {
            return Single.fromCallable(() -> TLPolicyLoader.init(startupContext, getVertex(),
                    OpaConfigurationConstants.OPA_CLIENT_PORT,
                    eventHandlers.get(0).getModuleContext().getApplicationId(),
                    initialSettings.getPolicyLoaderIntervalMs(), defaultLogger))
                    .flatMapCompletable(TLPolicyLoader::startPolicyLoading);
        } else {
            return Completable.complete();
        }
    }

    /**
     * Rx method to stop the ApplicationVerticle
     *
     * @return Completable
     */
    @Override
    public Completable onStop() {

        if (applicationModules.size() > 0 && startupContext != null) {
            return Observable.fromIterable(applicationModules)
                    .doOnNext(applicationModuleData -> defaultLogger.info("Stopping {}",
                            applicationModuleData.toString()))
                    .map(ApplicationModuleData::applicationModule)
                    .flatMapCompletable(m -> stopModule(m, startupContext))
                    .doOnError(ex -> defaultLogger.error("Failed to stop application modules: ", ex))
                    .doOnComplete(() -> defaultLogger.info("Successfully stopped all application modules"));
        }
        return Completable.complete()
                .doOnComplete(() -> defaultLogger.info("No application modules found to stop"));
    }

    private Completable stopModule(ApplicationModule module, Context stopContext) {
        return RxUtils.rxBlocking(() -> module.onFinish(stopContext), parent.threadPool);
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

        getModuleContext()
                .onSuccess(ign -> defaultLogger.info("Shutting down app, releasing resources ... "))
                // TODO Enhancement enable remove schemas per module from app on shutdown
//                .flatMap(moduleContext -> {
//                    SchemasRepo schemasRepo = SchemasRepo.getInstance(defaultLogger);
//                    if (schemasRepo != null) {
//                        return schemasRepo.removeSchemasForApp(moduleContext.getAppName())
//                                .map(() -> moduleContext);
//                    } else {
//                        return Try.success(moduleContext);
//                    }
//                })
                .flatMap(moduleContext -> WorldviewClientsCache.getInstance()
                        .removeWvClientsForApp(moduleContext.getAppName()));

        eventHandlers.forEach(handler -> {
            defaultLogger.debug("Unregistering handler: " + handler.toString());
            Try.run(() -> handler.eventBusHandler().unregister())
                    .onSuccess(() -> defaultLogger.debug("Successfully unregistered event handlers"))
                    .onFailure(ex -> defaultLogger.error("Failed to unregister event handlers", ex));
        });

        var completableProcessor = processorList.stream()
                .map(TLEventProcessor::unregister)
                .collect(Collectors.toList());

        return Completable.merge(completableProcessor)
                .doOnComplete(() -> defaultLogger.debug("Successfully unregistered event processors"))
                .doOnError(ex -> defaultLogger.error("Failed to unregister event processors", ex))
                .onErrorComplete();
    }

    @Override
    Completable registerEventsAndAppModules(ModuleContext moduleContext, AnnotationProcessor annotationProcessor) {
        return Single.just(annotationProcessor)
                .doOnSuccess(processor -> processor.setDeployedAt(moduleContext.getDeployedAt()))
                .onErrorResumeNext(ex ->
                        Single.error(new NullPointerException("Failed to create AnnotationProcessor")))
                // use that annotation processor to register event handlers
                .flatMap(processor -> registerEventHandlers(processor, moduleContext))
                // use that annotation processor to register application modules
                .flatMap(processor -> registerApplicationModules(processor, moduleContext))
                .doOnError(err -> defaultLogger.error("Error While registering Annotation Processor: ", err))
                .ignoreElement();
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
                parent.getBasePackageForEvents(), TLHandler.class)
                .onErrorReturnItem(Lists.newArrayList())
                .flatMapCompletable(listClasses -> Observable.fromIterable(listClasses)
                        .flatMapSingle(classHandler -> convertToHandlerData(classHandler, moduleContext,
                                annotationProcessor))
                        .flatMapCompletable(this::registerEvent)
                        // ignore the error if handlers fail to register
                        .onErrorComplete())
                .doOnComplete(() -> defaultLogger.debug("Total Event Handlers registered: " + eventHandlers.size()))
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
                parent.getBasePackageForHandlers(), TLApplicationModule.class)
                .onErrorReturnItem(Lists.newArrayList())
                .flatMapCompletable(listClasses -> Observable.fromIterable(listClasses)
                        .flatMapCompletable(classHandler ->
                                convertToAppModule(classHandler)
                                        .flatMapCompletable(ign ->
                                                loadSchemasToCacheRepo(moduleContext, classHandler, defaultLogger))
                                        // ignore the error if modules fails to register or fail to load schemas,
                                        // move to next
                                        .onErrorComplete()))
                .doOnComplete(() ->
                        defaultLogger.debug("Total Application Modules registered: " + applicationModules.size()))
                .andThen(Single.just(annotationProcessor));
    }


    private Completable registerEvent(EventHandlerData handlerData) {
        return TLEventProcessor.builder()
                .withVertx(getVertex())
                .withEventHandlerData(handlerData)
                .withModuleConfigMap(initialSettings.getModuleConfigMap())
                .withThreadPool(parent.threadPool)
                .withLicensePlate(defaultLogger.getLicensePlate())
                .build()
                .doOnSuccess(processor -> processorList.add(processor))
                .flatMap(processor -> processor.register())
                .doOnError(ex -> defaultLogger.error("failed to register event handler, error: ", ex))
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
                .onErrorResumeNext(ex ->
                        Single.error(new IllegalArgumentException("Error creating handler: ", ex)));
    }

    private Single<ApplicationModuleDataBuilder> createApplicationModule(Class clazz,
                                                                         ApplicationModuleDataBuilder builder) {

        return Single.fromCallable(() -> clazz.getDeclaredConstructor().newInstance())
                .onErrorResumeNext(ex -> Single.error(new IllegalArgumentException("The class "
                        + clazz.getSimpleName() + " is not a valid application module")))
                .flatMap(instance -> {
                    if (instance instanceof ApplicationModule) {
                        return Single.fromCallable(() ->
                                builder.withApplicationModule((ApplicationModule) instance));
                    } else {
                        return Single.error(new IllegalArgumentException("The class "
                                + clazz.getSimpleName() + " is not a valid app module"
                        ));
                    }
                });
    }

    private Single<EventHandlerDataBuilder> getInputEventFromAnnotation(Class handler,
                                                                        EventHandlerDataBuilder builder,
                                                                        AnnotationProcessor annotationProcessor) {
        return Single.just(annotationProcessor)
                .flatMap(ap -> ap.getAnnotation(handler, TLHandler.class)
                        .map(Single::just)
                        .getOrElseGet(Single::error))
                .map(annotation -> builder.withInputEvent(annotation.input()).withOutputEvent(annotation.output()));
    }

    private Single<EventHandlerData> convertToHandlerData(Class classHandler, ModuleContext moduleContext,
                                                          AnnotationProcessor annotationProcessor) {

        return Single.fromCallable(() -> EventHandlerData.builder(getVertex(), defaultLogger))
                .flatMap(builder -> createHandler(classHandler, builder)
                        .flatMap(dataBuilder ->
                                getInputEventFromAnnotation(classHandler,
                                        dataBuilder, annotationProcessor))
                        .map(dataBuilder -> dataBuilder.withModuleContext(moduleContext))
                        .map(dataBuilder -> dataBuilder.withHandler(classHandler))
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

    /**
     * Save seed data to WV
     *
     * @param moduleSeedData ModuleSeedData
     * @return Completable
     */
    private Completable saveModuleSaveDataToWv(ModuleSeedData moduleSeedData) {
        String appName = parent.config.getString("appName");
        String dataspace = moduleSeedData.getDataspace();
        return Single.fromCallable(() -> getDatabase(appName, dataspace))
                .flatMapCompletable(wvclient -> {
                    // If have seed data to load, make that wv client
                    // can be accessible from Application Module to use the seed dat
                    return getValidDataEntryFromSeedData(moduleSeedData)
                            .flatMapCompletable(dataEntries -> {
                                WriteContext writeContext = WriteContext.builder().build();
                                // Batch write to WV and skip the version check for loading the seed data
                                return saveRecordsToWv(wvclient, dataEntries, writeContext);
                            });
                });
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
                        .filter(entry -> shouldWriteSeed(existingIds, entry, defaultLogger))
                        .collect(Collectors.toList()))
                .doOnSuccess(seedData -> defaultLogger.info(format("Saving %d entries to WV", seedData.size())))
                .filter(seedData -> seedData.size() > 0)
                .map(seedData -> wvclient.createWriteBatch().create(seedData, options))
                .filter(Try::isSuccess)
                .map(Try::get)
                .flatMap(batch -> Maybe.fromSingle((wvclient.batchWrite(batch, writeContext))))
                .map(writeResult -> {
                    if (writeResult.isSuccess()) {
                        defaultLogger.info("Successfully batch write seed data records to wv");
                    } else {
                        String errMsg = "Fail to save seed data records to WV";
                        defaultLogger.error(errMsg, writeResult.getCause());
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

    /**
     * Method to fetch records to be written to wv from seed data
     *
     * @param moduleSeedData ModuleSeedData
     * @return Single of List of string
     */
    private static Single<List<String>> getValidDataEntryFromSeedData(ModuleSeedData moduleSeedData) {
        return Single.just(moduleSeedData)
                .onErrorResumeNext(ign -> Single.error(new NullPointerException("Found null Seed Data")))
                .flatMap(moduleSeedD -> Observable.fromIterable(moduleSeedD.getSeedData())
                        .map(ModuleSeedData.SeedDataEntry::getData)
                        .filter(StringUtils::isNotEmpty)
                        .map(rawRecord -> rawRecord.replace("\\", ""))
                        .toList());
    }

    private static boolean shouldWriteSeed(List<String> ids, String json, ContextLogger logger) {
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
}
