package com.tracelink.tde.sdk;

import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import com.tracelink.tde.api.ApplicationModule;
import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.TLEventHandlerReactive;
import com.tracelink.tde.api.annotation.TLApplicationModule;
import com.tracelink.tde.api.annotation.TLHandler;
import com.tracelink.tde.api.context.AWSClient;
import com.tracelink.tde.api.context.Clients;
import com.tracelink.tde.api.database.Database;
import com.tracelink.tde.api.database.context.WriteContext;
import com.tracelink.tde.api.database.request.WriteBatch;
import com.tracelink.tde.api.database.request.WriteOptions;
import com.tracelink.tde.api.database.result.BatchWriteResult;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.pojos.headers.HeaderContextV1;
import com.tracelink.tde.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;
import com.tracelink.tde.sdk.annotations.AnnotationProcessor;
import com.tracelink.tde.sdk.awsclient.TLAwsRegistry;
import com.tracelink.tde.sdk.context.DefaultClients;
import com.tracelink.tde.sdk.context.DefaultContext;
import com.tracelink.tde.sdk.context.ModuleContext;
import com.tracelink.tde.sdk.context.ModuleSeedData;
import com.tracelink.tde.sdk.context.SchemasRepo;
import com.tracelink.tde.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.tde.sdk.database.worldview.WorldviewDatabaseImpl;
import com.tracelink.tde.sdk.event.client.TLEventClient;
import com.tracelink.tde.sdk.events.EventHandlerData;
import com.tracelink.tde.sdk.events.EventHandlerData.EventHandlerDataBuilder;
import com.tracelink.tde.sdk.events.TLEventProcessorFactory;
import com.tracelink.tde.sdk.models.ApplicationModuleData;
import com.tracelink.tde.sdk.models.ApplicationModuleData.ApplicationModuleDataBuilder;
import com.tracelink.tde.sdk.prefixlookup.PrefixLookupRegistry;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.core.Future;
import io.vertx.reactivex.core.eventbus.MessageConsumer;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.nio.charset.Charset;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static java.lang.String.format;

public class TLApplicationVerticle extends TLBaseVerticle {
    public static final String SCHEMAS_DIR_TYPES = "/schemas/types";
    public static final String SCHEMAS_DIR_RELATIONSHIPS = "/schemas/relationships";
    public static final String LOCAL_CONFIG_NAME = "localConfig.json";
    public static final String INITIAL_OUTBOUND_DATASPACE_CONFIG_NAME = "initialOutboundDataSpace";
    public static final String INITIAL_INTERNAL_DATASPACE_CONFIG_NAME = "initialInternalDataSpace";
    public static final String INITIAL_OWNER_CONFIG_NAME = "initialOwner";
    public static final String INITIAL_LICENSE_PLATE = "initialLicensePlate";
    public static final List<String> SCHEMA_DIRS = Lists.newArrayList(SCHEMAS_DIR_TYPES, SCHEMAS_DIR_RELATIONSHIPS);
    private Logger logger = LoggerFactory.getLogger(TLApplicationVerticle.class);
    private AnnotationProcessor annotationProcessor;
    private List<EventHandlerData> eventHandlers = Lists.newArrayList();
    private List<ApplicationModuleData> applicationModules = Lists.newArrayList();
    private TLEventProcessorFactory eventProcessorFactory;
    private ModuleContext moduleContext;
    private Map<String, Object> moduleConfigMap;
    private SchemasRepo schemasRepo;
    private Database initialDatabase;
    private String initialInternalDataSpace;
    private String initialOutboundDataSpace;
    private String s3bucket;
    private String seedFilePath;
    private String initialOwner;
    private HeadersInternalRequestHeaderV1 internalHeader;

    @Override
    protected String getVerticleName() {
        return null;
    }

    private Single<com.tracelink.tde.api.context.Context> createContext() {

        WorldviewClientsCache.getInstance().init(vertx);
        getInitialSettings();
        TLEventClient tlEventClient = new TLEventClient(vertx, PrefixLookupRegistry.getPrefixLookupManager());
        AWSClient awsClient = TLAwsRegistry.getClient();
        return loadSeedDataWithoutRetry(awsClient)
                .toSingle(() -> {
                    Clients clients = new DefaultClients(tlEventClient, awsClient, initialDatabase);
                    return DefaultContext.builder()
                            .withClients(clients)
                            .withConfiguration(moduleConfigMap)
                            .withEventHeaders(internalHeader)
                            .build();
                });
    }

    private Completable loadSeedDataWithRetry(AWSClient awsClient) {
        // load seed data
        // also works for local mode if have valid local config
        if (!Strings.isNullOrEmpty(s3bucket) && !Strings.isNullOrEmpty(seedFilePath)) {
            // Will retry if any error happens during loading seed file
            return loadSeedData(awsClient)
                    .doOnComplete(() -> logger.info("successfully loaded the seed data"))
                    .onErrorResumeNext(error -> {
                        logger.error("failed to load seed data, will retry...", error);
                        return Completable.timer(3000, TimeUnit.MILLISECONDS)
                                .andThen(loadSeedDataWithRetry(awsClient));
                    });
        } else {
            logger.info("no seed file to load, just go ahead...");
        }

        return Completable.complete();
    }

    private Completable loadSeedDataWithoutRetry(AWSClient awsClient) {
        // load seed data
        // also works for local mode if have valid local config
        if (!Strings.isNullOrEmpty(s3bucket) && !Strings.isNullOrEmpty(seedFilePath)) {
            // Will retry if any error happens during loading seed file
            logger.info("Trying to load the seed data");
            return loadSeedData(awsClient);
        } else {
            logger.info("no seed file to load, just go ahead...");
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
        String appName = moduleContext.getAppName();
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

    private void loadLocalConfig() {
        Try.of(() -> ResourceUtils.loadResource(LOCAL_CONFIG_NAME))
                .filter(cfg -> !Strings.isNullOrEmpty(cfg))
                .onFailure(error -> logger.info("no local config found, just skip."))
                .onSuccess(this::parseLocalConfig);

    }

    private void parseLocalConfig(String cfgStr) {
        Try.ofNullable(cfgStr)
                .map(configStr -> Json.decodeValue(configStr, Map.class))
                .flatMap(cfgTry -> cfgTry.map(cfg -> new JsonObject(cfg)))
                .onSuccess(configJson -> {
                    configJson.getMap()
                            .forEach((name, value) -> config.put(name, value));
                    logger.info("Successfully get local config: " + config);
                })
                .onFailure(e -> logger.error("Local config is not valid", e));
    }

    /**
     * Load seed data to WV, if module has defined a seed file
     *
     * @param awsClient - awsClient
     * @return Single BatchWriteResult
     */
    private Completable loadSeedData(AWSClient awsClient) {

        logger.info(format("Have a seed file to load, s3 bucket: %s, file path: %s",
                s3bucket, seedFilePath));

        var s3Client = awsClient.s3ClientRx();
        return s3Client.getObject(s3bucket, seedFilePath)
                .doOnError(error -> logger.error("fail to get seed data from S3"))
                .map(String::new)
                .doOnSuccess(seedStr -> logger.info(format("got seed data %s from s3", seedStr)))
                .map(seedData -> Json.decodeValue(seedData, ModuleSeedData.class))
                .filter(Try::isSuccess)
                .map(Try::get)
                .doOnError(error -> logger.error("fail to decode to ModuleSeedData POJO"))
                .filter(moduleSeedData -> !Strings.isNullOrEmpty(moduleSeedData.getDataspace()))
                .filter(moduleSeedData -> moduleSeedData.getSeedData() != null
                        && !moduleSeedData.getSeedData().isEmpty())
                .doOnError(error ->
                        logger.error("no valid seed data to load, data or dataspace is empty?"))
                .switchIfEmpty(Single.error(
                        new IllegalArgumentException("no valid seed data to load, data or dataspace is empty?")))
                .flatMap(this::saveModuleSaveDataToWv)
                .flatMap(item -> item.map(Single::just).getOrElseGet(Single::error))
                .ignoreElement();

    }

    private HeadersInternalRequestHeaderV1 buildInitialInternalHeader() {

        if (!Strings.isNullOrEmpty(initialOutboundDataSpace) && !Strings.isNullOrEmpty(initialOwner)) {
            HeadersInternalRequestHeaderV1 initialHeader = new HeadersInternalRequestHeaderV1();
            HeaderContextV1 initialHeaderContext = new HeaderContextV1();
            initialHeaderContext.setOwnerId(initialOwner);
            initialHeader.setDataspace(initialOutboundDataSpace);
            initialHeader.setLicensePlate(INITIAL_LICENSE_PLATE);
            initialHeader.setContext(initialHeaderContext);
            return initialHeader;
        } else {
            return null;
        }
    }

    @Override
    protected void onStartup() {
        if (applicationModules.size() > 0) {

            createContext()
                    .flatMap(startupContext -> {
                        var onStartRoutines = applicationModules.stream()
                                .peek(m -> logger.info("Start {}", m.toString()))
                                .map(ApplicationModuleData::applicationModule)
                                .map(m -> vertx.rxExecuteBlocking(future ->
                                        Try.run(() -> m.onStart(startupContext))
                                                .onSuccess((Runnable) future::complete)
                                                .onFailure(future::fail))
                                ).collect(Collectors.toList());
                        List<Object> output = Lists.newArrayList();
                        return Maybe.merge(onStartRoutines)
                                .collect(() -> output, List::add);
                    }).subscribe(item -> {
                        logger.info("Successfully built the context");
                        return;
                    }, e -> {
                            logger.error("Some errors encountered while building the context");
                            return;
                            });
        }
    }

    @Override
    protected Maybe<Object> onStop()
            throws Exception {

        if (applicationModules.size() > 0) {
            createContext()
                    .flatMap(stopContext -> {
                        var onStartRoutines = applicationModules.stream()
                                .peek(m -> logger.info("Start {}", m.toString()))
                                .map(ApplicationModuleData::applicationModule)
                                .map(m -> vertx.rxExecuteBlocking(future ->
                                        Try.run(() -> m.onFinish(stopContext))
                                                .onSuccess((Runnable) future::complete)
                                                .onFailure(future::fail))
                                ).collect(Collectors.toList());
                        List<Object> output = Lists.newArrayList();
                        return Maybe.merge(onStartRoutines)
                                .collect(() -> output, List::add);
                    })
                    .subscribe();

        }

        return Maybe.empty();
    }

    @Override
    public Maybe<Object> rxUnRegisterConsumers() {
        eventHandlers.forEach((handler) -> handler.eventBusHandler().unregister());
        /**
         * Remove the WorldviewClient from WorldviewClientCache and
         * remove the schemas of this app from schemaRepo
         * so that when the updated application is deployed,
         * the updated schemas will be eager-loaded again.
         */
        schemasRepo.removeSchemasForApp(this.moduleContext.getAppName())
                .onFailure(e -> logger.error(e));
        WorldviewClientsCache
                .getInstance()
                .removeWvClientsForApp(this.moduleContext.getAppName())
                .onFailure(e -> logger.error(e));
        return Maybe.just("");
    }

    @Override
    public void registerConsumers(Future<Object> future) {

        if (isLocal) {
            loadLocalConfig();
        }

        getModuleContext()
                .onSuccess((moduleContext) -> {
                    this.moduleContext = moduleContext;
                })
                .onFailure(() -> {
                    future.fail(new IllegalStateException("Fail to build Module Context"));
                });

        // Initialize the Schema cache Repository
        schemasRepo = SchemasRepo.getInstance();
        // Initialize WV clients cache
        WorldviewClientsCache.getInstance().init(vertx);

        vertx.rxExecuteBlocking(f -> Try.run(() -> loadSchemasToCacheRepo(this.moduleContext))
                .onSuccess((Runnable) f::complete)
                .onFailure(f::fail))
                .subscribe();

        if (getBasePackage().length() == 0
                && (moduleContext.getJar() == null && moduleContext.getDeployedAt() == null)) {

            // Local mode doesn't have jar file, so it shouldn't fail
            if (!isLocal) {
                future.fail(
                        new IllegalStateException("Jar must be configured is package is null and deployedAt is null"));
                return;
            }
        }

        if (!disableRouting) {
            logger.info("prefix is: " + moduleContext.getPrefix());
        }

        eventProcessorFactory = new TLEventProcessorFactory(vertx);
        annotationProcessor = new AnnotationProcessor(this.getClass().getClassLoader());
        annotationProcessor.setDeployedAt(moduleContext.getDeployedAt());
        annotationProcessor.findAnnotatedClasses(moduleContext.getJar(), getBasePackage(), TLHandler.class)
                .orElse(Lists.newArrayList())
                .stream()
                .map(handler -> convertToHandlerData(handler, moduleContext))
                .peek(evt -> {
                    if (evt.isFailure()) {
                        logger.error("Failed to build event handler data", evt.getCause());
                    }
                })
                .filter(Try::isSuccess)
                .map(Try::get)
                .peek(evt -> logger.info("Event Handler found: " + evt))
                .forEach(this::registerEvent);

        annotationProcessor.findAnnotatedClasses(moduleContext.getJar(), getBasePackage(), TLApplicationModule.class)
                .orElse(Lists.newArrayList())
                .stream()
                .map(this::convertToAppModule)
                .peek(evt -> {
                    if (evt.isFailure()) {
                        logger.error("Failed to build application module data", evt.getCause());
                    }
                })
                .filter(Try::isSuccess)
                .map(Try::get)
                .forEach(evt -> logger.info("Application Module found: " + evt));
        future.complete();
    }


    private EventHandlerData registerEvent(EventHandlerData handlerData) {
        Try<MessageConsumer<String>> processor = eventProcessorFactory.createEventProcessor(handlerData).register();
        processor.peek(handlerData::setEventBusHandler);

        return handlerData;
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

    private Try<EventHandlerDataBuilder> getInputEventFromAnnotation(Class handler, EventHandlerDataBuilder builder) {
        final Try<TLHandler> annotation = annotationProcessor.getAnnotation(handler, TLHandler.class);
        return annotation
                .map(a -> builder.withInputEvent(a.input()));
    }

    private Try<EventHandlerData> convertToHandlerData(Class handler, ModuleContext moduleContext) {

        EventHandlerDataBuilder builder = EventHandlerData.builder();

        return createHandler(handler, builder)
                .flatMap(b -> getInputEventFromAnnotation(handler, b))
                .map(b -> b.withModuleContext(moduleContext))
                .map(b -> b.withHandler(handler))
                .map(EventHandlerDataBuilder::build)
                .peek(data -> eventHandlers.add(data));
    }

    private Try<ApplicationModuleData> convertToAppModule(Class clazz) {

        var builder = ApplicationModuleData.builder();

        return createApplicationModule(clazz, builder)
                .map(b -> b.withClazz(clazz))
                .map(ApplicationModuleDataBuilder::build)
                .peek(data -> applicationModules.add(data));
    }

    protected String getBasePackage() {
        return "";
    }

    private Single<Try<BatchWriteResult>> saveModuleSaveDataToWv(ModuleSeedData moduleSeedData) {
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
                                logger.info(format("Saving %d entries to WV", dataEntries.size()));
                                WriteContext writeContext = WriteContext.builder().build();
                                // Batch write to WV and skip the version check for loading the seed data
                                return saveRecordsToWv(wvclient, dataEntries, writeContext);
                            });
                })
                .getOrElseGet(Single::error);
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

    private Single<Try<BatchWriteResult>> saveRecordsToWv(Database wvclient, List<String> dataEntries,
                                                          WriteContext writeContext) {
        WriteBatch batch = wvclient.createWriteBatch();
        WriteOptions options = new WriteOptions();
        options.setSkipVerChk(true);
        batch.create(dataEntries, options);
        return wvclient.batchWrite(batch, writeContext)
                .map(writeResult -> {
                    if (writeResult.isSuccess()) {
                        logger.debug(format("Successfully batch write seed data records to wv"));
                    } else {
                        String errMsg = format("Fail to save seed data records to WV");
                        logger.error(errMsg, writeResult.getCause());
                    }
                    return writeResult;
                })
                .onErrorReturn(error -> Try.failure(error));
    }

    private List<String> listTypesAndRelationships() {
        return SCHEMA_DIRS.stream()
                .flatMap(this::listSchemaDir)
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

        Set<String> appSchemas = listTypesAndRelationships().stream()
                .map(this::retrieveSchema)
                .filter(Try::isSuccess)
                .map(Try::get)
                .collect(Collectors.toSet());

        schemasRepo.appendSchemasForApp(appName, appSchemas);
        loadSchemasLogs(appName, moduleName);
    }

    private Try<String> retrieveSchema(String type) {
        return Try.ofNullable(type)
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
