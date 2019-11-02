package com.tracelink.dnp.sdk;

import static com.tracelink.dnp.sdk.context.ModuleContext.getModuleContext;
import static java.lang.String.format;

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
import com.tracelink.dnp.api.database.request.WriteBatch;
import com.tracelink.dnp.api.database.request.WriteOptions;
import com.tracelink.dnp.api.database.result.BatchWriteResult;
import com.tracelink.dnp.api.database.result.ReadResult;
import com.tracelink.dnp.api.database.result.ReadResultEntry;
import com.tracelink.dnp.api.database.result.WriteResult;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.awsclient.TLAwsRegistry;
import com.tracelink.dnp.sdk.context.DefaultClients;
import com.tracelink.dnp.sdk.context.DefaultContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleSeedData;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.database.worldview.WorldviewDatabaseImpl;
import com.tracelink.dnp.sdk.events.TLEventProcessor;
import com.tracelink.dnp.sdk.events.client.TLEventClient;
import com.tracelink.dnp.sdk.events.impl.EventHandlerData;
import com.tracelink.dnp.sdk.events.impl.EventHandlerData.EventHandlerDataBuilder;
import com.tracelink.dnp.sdk.models.ApplicationModuleData;
import com.tracelink.dnp.sdk.models.ApplicationModuleData.ApplicationModuleDataBuilder;
import com.tracelink.dnp.sdk.prefixlookup.PrefixLookupRegistry;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.core.eventbus.MessageConsumer;

import java.nio.charset.Charset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

public class TLApplicationVerticle extends TLBaseVerticle {
    public static final String SCHEMAS_DIR_TYPES = "/schemas/types";
    public static final String SCHEMAS_DIR_RELATIONSHIPS = "/schemas/relationships";
    public static final String SCHEMAS_DIR_EVENTS = "/schemas/events";
    public static final String LOCAL_CONFIG_NAME = "localConfig.json";
    public static final String INITIAL_OUTBOUND_DATASPACE_CONFIG_NAME = "initialOutboundDataSpace";
    public static final String INITIAL_INTERNAL_DATASPACE_CONFIG_NAME = "initialInternalDataSpace";
    public static final String INITIAL_OWNER_CONFIG_NAME = "initialOwner";
    public static final String INITIAL_LICENSE_PLATE = "initialLicensePlate";
    public static final List<String> SCHEMA_DIRS = Lists.newArrayList(SCHEMAS_DIR_TYPES, SCHEMAS_DIR_RELATIONSHIPS);

    private Logger logger = LoggerFactory.getLogger(TLApplicationVerticle.class);
    private List<EventHandlerData> eventHandlers = Lists.newArrayList();
    private List<ApplicationModuleData> applicationModules = Lists.newArrayList();
    private ModuleContext moduleContext;
    private Map<String, Object> moduleConfigMap;
    private SchemasRepo schemasRepo;
    private Database initialDatabase;
    private String initialInternalDataSpace;
    private String initialOutboundDataSpace;
    private String s3bucket;
    private String seedFilePath;
    private String initialOwner;
    private HeadersInternalRequestHeaderV2 internalHeader;
    private Context startupContext;
    private List<TLEventProcessor> processorList = new ArrayList<>();

    @Override
    protected String getVerticleName() {
        return null;
    }

    private Single<com.tracelink.dnp.api.context.Context> createContext() {

        WorldviewClientsCache.getInstance().init(vertx);
        TLEventClient tlEventClient = new TLEventClient(vertx, PrefixLookupRegistry.getPrefixLookupManager());
        AWSClient awsClient = TLAwsRegistry.getClient();
        return loadSeedDataWithoutRetry(awsClient)
                .andThen(Single.defer(() -> Single.fromCallable(() -> {
                    Clients clients = new DefaultClients(tlEventClient, awsClient, initialDatabase);
                    return DefaultContext.builder()
                            .withClients(clients)
                            .withConfiguration(moduleConfigMap)
                            .withEventHeaders(internalHeader)
                            .build();
                })));
    }

    private Completable loadSeedDataWithRetry(AWSClient awsClient) {
        // load seed data
        // also works for local mode if have valid local config
        if (!Strings.isNullOrEmpty(s3bucket) && !Strings.isNullOrEmpty(seedFilePath)) {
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
        if (!Strings.isNullOrEmpty(s3bucket) && !Strings.isNullOrEmpty(seedFilePath)) {
            // Will retry if any error happens during loading seed file
            logger.info("Trying to load the seed data ...");
            return loadSeedData(awsClient);
        } else {
            logger.warn("no seed file to load, just go ahead...");
        }

        return Completable.complete();
    }

    private void getInitialSettings() {
        moduleConfigMap = Try.ofNullable(config)
                .map(c -> c.getJsonObject("moduleConfigMap"))
                .filter(Objects::nonNull)
                .map(jsonObject -> jsonObject.mapTo(Map.class))
                .orElse(Maps.newHashMap());

        // Get s3bucket from config map
        s3bucket = Try.ofNullable(moduleConfigMap.get("s3bucket"))
                .map(Object::toString).orElse("");
        // Get seedFilePath from config map
        seedFilePath = Try.ofNullable(moduleConfigMap.get("seedFilePath"))
                .map(Object::toString).orElse("");
        // Get initialInternalDataSpace from config map
        initialInternalDataSpace = Try.ofNullable(moduleConfigMap)
                .map(moduleConfig -> moduleConfig.get(INITIAL_INTERNAL_DATASPACE_CONFIG_NAME).toString())
                .orElse("");
        // Get initialOutboundDataSpace from config map
        initialOutboundDataSpace = Try.ofNullable(moduleConfigMap)
                .map(moduleConfig -> moduleConfig.get(INITIAL_OUTBOUND_DATASPACE_CONFIG_NAME).toString())
                .orElse("");
        // Get initialOwner from config map
        initialOwner = Try.ofNullable(moduleConfigMap)
                .map(moduleConfig -> moduleConfig.get(INITIAL_OWNER_CONFIG_NAME).toString())
                .orElse("");
        String appName = Try.ofNullable(moduleContext)
                .map(ModuleContext::getAppName)
                .onFailure(ex -> logger.error("Failed to get the application Name: " + ex.getCause().getMessage()))
                .orElse("");
        if (!Strings.isNullOrEmpty(appName) && !Strings.isNullOrEmpty(initialInternalDataSpace)) {
            String dbName = String.format("%s-%s-db", appName, initialInternalDataSpace);
            initialDatabase = WorldviewClientsCache.getInstance()
                    .getWvClient(Pair.of(dbName, appName))
                    .getOrElseGet(error -> {
                        logger.error(format("fail to get wv client for %s", dbName), error);
                        return new WorldviewDatabaseImpl(vertx);
                    });
        } else {
            initialDatabase = new WorldviewDatabaseImpl(vertx);
        }
        internalHeader = buildInitialInternalHeader();
    }

    /**
     * Load seed data to WV, if module has defined a seed file
     *
     * @param awsClient - awsClient
     * @return Single BatchWriteResult
     */
    private Completable loadSeedData(AWSClient awsClient) {

        if (StringUtils.isEmpty(s3bucket) || StringUtils.isEmpty(seedFilePath)) {
            // log an error if there is no seed info
            return Completable.error(
                    new IllegalArgumentException("no valid seed data to load, data or dataspace is empty?"))
                    .doOnError(ex -> logger.error(ex.getMessage()))
                    .onErrorComplete();
        }

        logger.info(format("Have a seed file to load, s3 bucket: %s, file path: %s",
                s3bucket, seedFilePath));
        return Maybe.fromCallable(awsClient::s3ClientRx)
                .doOnError(error -> logger.error("Failed to get s3Client: " + error.getMessage()))
                .flatMap(s3Client -> s3Client.getObject(s3bucket, seedFilePath))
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

    private HeadersInternalRequestHeaderV2 buildInitialInternalHeader() {

        if (!Strings.isNullOrEmpty(initialOutboundDataSpace) && !Strings.isNullOrEmpty(initialOwner)) {
            HeadersInternalRequestHeaderV2 initialHeader = new HeadersInternalRequestHeaderV2();
            HeaderContextV2 initialHeaderContext = new HeaderContextV2();
            initialHeaderContext.setOwnerId(initialOwner);
            initialHeader.setDataspace(initialOutboundDataSpace);
            initialHeader.setLicensePlate(INITIAL_LICENSE_PLATE);
            initialHeader.setContext(initialHeaderContext);
            return initialHeader;
        } else {
            return null;
        }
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
                    .doOnSuccess(ign -> logger.info("Successfully built the context"))
                    .doOnError(ex -> logger.error("Some errors encountered while building the context", ex))
                    .flatMapCompletable(startupContext -> Observable.fromIterable(applicationModules)
                            .switchIfEmpty(Observable.empty())
                            .doOnNext(applicationModuleData -> logger.info("Starting {}:",
                                    applicationModuleData.toString()))
                            .map(ApplicationModuleData::applicationModule)
                            .flatMapCompletable(applicationModule -> RxUtils.rxBlocking(() ->
                                    applicationModule.onStart(startupContext), threadPool))
                            .doOnError(ex -> logger.error("Failed to start application module", ex)))
                    .doOnComplete(() -> logger.info("Successfully started all application modules"));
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

        return Single.just(true)
                .doOnSuccess(ign -> logger.info("Shutting down app, releasing resources ... "))
                .flatMapCompletable(ign -> {
                    if (schemasRepo != null) {
                        return Completable.fromAction(() ->
                                schemasRepo.removeSchemasForApp(this.moduleContext.getAppName())
                                        .map(Single::just)
                                        .getOrElseGet(Single::error))
                                .onErrorComplete();
                    } else {
                        logger.info("No schemas available to be removed from app");
                        return Completable.complete();
                    }
                })
                .doOnError(ex -> logger.error("Failed to remove Schema for app", ex))
                .onErrorComplete()
                .andThen(Completable.defer(() -> Completable.fromAction(() -> WorldviewClientsCache
                        .getInstance()
                        .removeWvClientsForApp(this.moduleContext.getAppName()).get())
                        .doOnError(ex -> logger.error("Failed to remove WVClients for app", ex))
                        .doOnComplete(() -> logger.debug("Successfully removed WVClients for app")))
                        .onErrorComplete())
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
                .onSuccess((moduleContext) -> {
                    this.moduleContext = moduleContext;
                })
                .orElseThrow(e -> new IllegalStateException("Fail to build Module Context"));

        getInitialSettings();

        // Initialize the Schema cache Repository
        schemasRepo = SchemasRepo.getInstance();
        // Initialize WV clients cache
        WorldviewClientsCache.getInstance().init(vertx);

        Completable.fromAction(() -> loadSchemasToCacheRepo(this.moduleContext))
                .doOnComplete(() -> logger.info("Finished loading schemas to cache repos"))
                .doOnError(ex -> logger.error("Failed to load schemas to cache", ex))
                .subscribe();

        if (getBasePackageForEvents().length() == 0
                && (moduleContext.getJar() == null && moduleContext.getDeployedAt() == null)) {

            // Local mode doesn't have jar file, so it shouldn't fail
            if (!isLocal) {
                throw new IllegalStateException("Jar must be configured is package is null and deployedAt is null");
            }
        }

        if (!disableRouting) {
            logger.info("prefix is: " + moduleContext.getPrefix());
        }

        // use annotation processor to go through the jar and register event handlers and application modules

        // create annotation processor
        Single.fromCallable(() -> new AnnotationProcessor(this.getClass().getClassLoader()))
                .doOnSuccess(annotationProcessor -> logger.debug("Created AnnotationProcessor"))
                .doOnSuccess(annotationProcessor -> annotationProcessor.setDeployedAt(moduleContext.getDeployedAt()))
                .doOnError(ex -> logger.error("Failed to create AnnotationProcessor: ", ex))
                .onErrorResumeNext(ex -> Single.error(new NullPointerException("Failed to create AnnotationProcessor")))
                // use that annotation processor to register event handlers
                .flatMap(this::registerEventHandlers)
                // use that annotation processor to register application modules
                .flatMap(this::registerApplicationModules)
                .ignoreElement()
                .doOnComplete(() -> {
                    logger.debug("Total Event Handlers registered: " + eventHandlers.size());
                    logger.debug("Total Event Processors registered: " + processorList.size());
                    logger.debug("Total Application Modules registered: " + applicationModules.size());
                })
                .subscribe();
    }

    /**
     * Helper method to register event handlers
     *
     * @param annotationProcessor AnnotationProcessor
     * @return Single of AnnotationProcessor
     */
    private Single<AnnotationProcessor> registerEventHandlers(AnnotationProcessor annotationProcessor) {
        return annotationProcessor.findAnnotatedClasses(moduleContext.getJar(),
                getBasePackageForEvents(), TLHandler.class)
                .onErrorReturnItem(Lists.newArrayList())
                .flatMapCompletable(listClasses -> Observable.fromIterable(listClasses)
                        .flatMap(classHandler -> convertToHandlerData(classHandler, moduleContext, annotationProcessor))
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
    private Single<AnnotationProcessor> registerApplicationModules(AnnotationProcessor annotationProcessor) {
        return annotationProcessor.findAnnotatedClasses(moduleContext.getJar(),
                getBasePackageForHandlers(), TLApplicationModule.class)
                .onErrorReturnItem(Lists.newArrayList())
                .flatMapCompletable(listClasses -> Observable.fromIterable(listClasses)
                        .flatMapCompletable(classHandler -> Single.fromCallable(() -> convertToAppModule(classHandler)
                                .orElseThrow(ex -> new RuntimeException("Failed to convert to app module:", ex)))
                                .doOnError(ex ->
                                        logger.error("Failed to build application module data", ex.getCause()))
                                .doOnSuccess(evt -> logger.info("Application Module found: " + evt))
                                .ignoreElement()
                                // ignore the error if modules fails to register, move to next
                                .onErrorComplete()))
                .andThen(Single.just(annotationProcessor));
    }


    private Completable registerEvent(EventHandlerData handlerData) {
        return TLEventProcessor.builder()
                .withVertx(vertx)
                .withEventHandlerData(handlerData)
                .withModuleConfigMap(moduleConfigMap)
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

    private Try<EventHandlerDataBuilder> createHandler(Class handler, EventHandlerDataBuilder builder) {

//          TODO: This does not propagate the exception
//        final Try<Object> instance = Try.of(() -> handler.getDeclaredConstructor().newInstance())
//                .orElse( () -> { throw new IllegalArgumentException("The class "
//                        + handler.getSimpleName()
//                        + " is not a valid event handler");
//                });
//
        final Try<Object> instance = Try.of(() -> {
            try {
                return handler.getDeclaredConstructor().newInstance();
            } catch (Throwable ex) {
                throw new RuntimeException(ex);
            }
        })
                .orElse(() -> Try.failure(new IllegalArgumentException("The class "
                        + handler.getSimpleName()
                        + " is not a valid event handler")));

        if (instance.isFailure()) {
            return Try.failure(instance.getCause());
        }

        if (instance.get() instanceof TLEventHandlerReactive) {
            return instance.map(i -> builder.withReactiveInstance((TLEventHandlerReactive) i));
        } else if (instance.get() instanceof TLEventHandler) {
            return instance.map(i -> {
                try {
                    return builder.withSyncInstance((TLEventHandler) i);
                } catch (HttpCodedException e) {
                    throw new IllegalArgumentException("Error creating handler: " + e.getErrorMessage(), e);
                }
            });
        } else {
            return Try.failure(new IllegalArgumentException("The class "
                    + handler.getSimpleName()
                    + " is not a valid event handler"
            ));
        }
    }

    private Try<ApplicationModuleDataBuilder> createApplicationModule(Class clazz,
                                                                      ApplicationModuleDataBuilder builder) {
        final Try<Object> instance = Try.of(() -> clazz.getDeclaredConstructor().newInstance())
                .orElse(Try.failure(new IllegalArgumentException("The class "
                        + clazz.getSimpleName()
                        + " is not a valid application module"))
                );

        if (instance.isFailure()) {
            return Try.failure(instance.getCause());
        }

        if (instance.get() instanceof ApplicationModule) {
            return instance.map(i -> builder.withApplicationModule((ApplicationModule) i));
        } else {
            return Try.failure(new IllegalArgumentException("The class "
                    + clazz.getSimpleName()
                    + " is not a valid app module"
            ));
        }
    }

    private Try<EventHandlerDataBuilder> getInputEventFromAnnotation(Class handler, EventHandlerDataBuilder builder,
                                                                     AnnotationProcessor annotationProcessor) {
        final Try<TLHandler> annotation = annotationProcessor.getAnnotation(handler, TLHandler.class);
        return annotation
                .map(a -> builder.withInputEvent(a.input()));
    }

    private Observable<EventHandlerData> convertToHandlerData(Class classHandler, ModuleContext moduleContext,
                                                              AnnotationProcessor annotationProcessor) {

        EventHandlerDataBuilder builder = EventHandlerData.builder();

        return createHandler(classHandler, builder)
                .flatMap(eventHandlerDataBuilder -> getInputEventFromAnnotation(classHandler, eventHandlerDataBuilder,
                        annotationProcessor))
                .map(b -> b.withModuleContext(moduleContext))
                .map(b -> b.withHandler(classHandler))
                .map(EventHandlerDataBuilder::build)
                .peek(data -> eventHandlers.add(data))
                .map(Observable::just)
                .getOrElseGet(Observable::error);
    }

    private Try<ApplicationModuleData> convertToAppModule(Class clazz) {

        var builder = ApplicationModuleData.builder();

        return createApplicationModule(clazz, builder)
                .map(b -> b.withClazz(clazz))
                .map(ApplicationModuleDataBuilder::build)
                .peek(data -> applicationModules.add(data));
    }

    protected String getBasePackageForEvents() {
        return "";
    }


    protected String getBasePackageForHandlers() {
        return "";
    }

    private Completable saveModuleSaveDataToWv(ModuleSeedData moduleSeedData) {
        String appName = config.getString("appName");
        String dataspace = moduleSeedData.getDataspace();
        String dbName = String.format("%s-%s-db", appName, dataspace);
        return WorldviewClientsCache.getInstance()
                .getWvClient(Pair.of(dbName, appName))
                .flatMap(wvclient -> {
                    // If have seed data to load, make that wv client
                    // can be accessible from Application Module to use the seed data
                    initialDatabase = wvclient;
                    return getValidDataEntryFromSeedData(moduleSeedData)
                            .map(dataEntries -> {
                                WriteContext writeContext = WriteContext.builder().build();
                                // Batch write to WV and skip the version check for loading the seed data
                                return saveRecordsToWv(wvclient, dataEntries, writeContext);
                            });
                })
                .getOrElseGet(Completable::error);
    }

    private Try<List<String>> getValidDataEntryFromSeedData(ModuleSeedData moduleSeedData) {
        return Try.ofNullable(moduleSeedData)
                .map(seedData -> {
                    return seedData.getSeedData()
                            .stream()
                            .map(entry -> entry.getData())
                            .filter(dataEntryStr -> !Strings.isNullOrEmpty(dataEntryStr))
                            .map(rawRecord -> rawRecord.replace("\\", ""))
                            .map(record -> {
                                logger.debug(format("valid record that will write to wv, record is: %s", record));
                                return record;
                            })
                            .collect(Collectors.toList());
                });
    }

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
                        logger.info(format("Successfully batch write seed data records to wv"));
                    } else {
                        String errMsg = format("Fail to save seed data records to WV");
                        logger.error(errMsg, writeResult.getCause());
                    }
                    return "";
                })
                .toSingle("")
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
        if  (id != null && ids.contains(id)) {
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
     * @return List of String
     */
    private List<String> listTypesAndRelationships() {
        return SCHEMA_DIRS.stream()
                .flatMap(this::listSchemaDir)
                .collect(Collectors.toList());
    }

    /**
     * Helper method to return list of file location containing schema for events
     *
     * @return List of String
     */
    private List<String> listEventsDirectory() {
        return listSchemaDir(SCHEMAS_DIR_EVENTS)
                .collect(Collectors.toList());
    }

    private Stream<String> listSchemaDir(String location) {
        return Try.of(() -> IOUtils.readLines(TLApplicationVerticle.class.getResourceAsStream(location),
                Charset.defaultCharset())).orElse(Lists.newArrayList()).stream()
                .map(str -> location + "/" + str);
    }

    private void loadSchemasToCacheRepo(ModuleContext moduleContext) {
        String appName = moduleContext.getAppName();
        String moduleName = moduleContext.getModuleName();

        Set<String> appSchemas = listTypesAndRelationships()
                .stream()
                .map(this::retrieveSchema)
                .filter(Try::isSuccess)
                .map(Try::get)
                .collect(Collectors.toSet());
        schemasRepo.appendSchemasForApp(appName, appSchemas);
        loadSchemasLogs(appName, moduleName);

        // now load the event schemas as well
        Observable.fromIterable(listEventsDirectory())
                .flatMapCompletable(eventLocation -> Single.fromCallable(() -> retrieveSchema(eventLocation)
                        .orElseThrow(ex -> new RuntimeException("Invalid Schema for event: " + eventLocation)))
                        .doOnSuccess(eventSchema -> schemasRepo.appendSchemaForEvent(eventLocation, eventSchema))
                        .doOnError(ex -> logger.error(ex.getMessage()))
                        .ignoreElement()
                        .onErrorComplete())
                .doOnComplete(() -> schemasRepo.logEventsSchema())
                .subscribe();
    }

    /**
     * Helper method to retrieve schema from file location
     *
     * @param fileLocation File location for retrieving schema
     * @return Try of String
     */
    private Try<String> retrieveSchema(String fileLocation) {
        return Try.ofNullable(fileLocation)
                .map(ResourceUtils::loadResource);
    }

    /**
     * @param appName    appName
     * @param moduleName moduleName
     */
    private void loadSchemasLogs(String appName, String moduleName) {

        Set<String> schemasForApp = schemasRepo.getSchemasForApp(appName);

        logger.info(String.format("%s schemas loaded for app:%s from module:%s",
                schemasForApp.size(),
                appName,
                moduleName));

        logger.info("The schemas are listed below:");
        for (String schema : schemasForApp) {
            logger.info(schema);
        }
        logger.info("Done listing all schemas");
    }

}
