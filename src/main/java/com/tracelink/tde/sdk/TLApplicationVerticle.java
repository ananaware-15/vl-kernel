package com.tracelink.tde.sdk;

import com.google.common.base.Strings;
import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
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
import com.tracelink.tde.api.context.S3Client;
import com.tracelink.tde.api.database.Database;
import com.tracelink.tde.api.database.context.WriteContext;
import com.tracelink.tde.api.exceptions.HttpCodedException;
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
import io.reactivex.Maybe;
import io.vertx.core.logging.Logger;
import io.vertx.core.logging.LoggerFactory;
import io.vertx.reactivex.core.Context;
import io.vertx.reactivex.core.Future;
import io.vertx.reactivex.core.eventbus.MessageConsumer;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collector;
import java.util.stream.Collectors;

public class TLApplicationVerticle extends TLBaseVerticle {
    private Logger logger = LoggerFactory.getLogger(TLApplicationVerticle.class);

    private AnnotationProcessor annotationProcessor;
    private List<EventHandlerData> eventHandlers = Lists.newArrayList();
    private List<ApplicationModuleData> applicationModules = Lists.newArrayList();
    private TLEventProcessorFactory eventProcessorFactory;
    private ModuleContext moduleContext;
    private Map<String, Object> moduleConfigMap;

    @Override
    protected String getVerticleName() {
        return null;
    }

    private com.tracelink.tde.api.context.Context createContext() {

        TLEventClient tlEventClient = new TLEventClient(vertx, PrefixLookupRegistry.getPrefixLookupManager());
        AWSClient awsClient = TLAwsRegistry.getClient();
        WorldviewClientsCache.getInstance().init(vertx);
        Database worldview = new WorldviewDatabaseImpl(vertx);
        Clients clients = new DefaultClients(tlEventClient, awsClient, worldview);
        moduleConfigMap = Try.ofNullable(config)
                .map(c -> c.getJsonObject("moduleConfigMap"))
                .filter(Objects::nonNull)
                .map(jsonObject -> jsonObject.mapTo(Map.class))
                .orElse(Maps.newHashMap());
        if (!isLocal) {
            loadSeedData(awsClient);
        }
        return new DefaultContext(clients, moduleConfigMap);
    }

    /**
     * Load seed data to WV, if module has defined a seed file
     * @param awsClient - awsClient
     */
    private void loadSeedData(AWSClient awsClient) {
        // Get s3bucket and seedFilePath from config map
        String s3bucket = Try.ofNullable(moduleConfigMap.get("s3bucket").toString()).orElse("");
        String seedFilePath = Try.ofNullable(moduleConfigMap.get("seedFilePath").toString()).orElse("");

        if (!Strings.isNullOrEmpty(s3bucket) && !Strings.isNullOrEmpty(seedFilePath)) {
            logger.info(String.format("Have a seed file to load, s3 bucket: %s, file path: %s",
                    s3bucket, seedFilePath));

            S3Client s3Client = awsClient.s3Client();
            Try.of(() -> s3Client.getObject(s3bucket, seedFilePath))
                    .map(bytes -> new String(bytes))
                    .flatMap(seedData -> Json.decodeValue(seedData, ModuleSeedData.class))
                    .filter(moduleSeedData -> !Strings.isNullOrEmpty(moduleSeedData.getDataspace()))
                    .filter(moduleSeedData -> moduleSeedData.getSeedData() != null
                            && !moduleSeedData.getSeedData().isEmpty())
                    .andThen(moduleSeedData -> {
                        String appName = config.getString("appName");
                        String dataspace = moduleSeedData.getDataspace();
                        WorldviewClientsCache.getInstance()
                                .getWvClient(Pair.of(appName, dataspace))
                                .andThen(wvclient -> {
                                    List<String> dataEntries = moduleSeedData.getSeedData()
                                            .stream()
                                            .map(dataEntry -> Json.encode(dataEntry))
                                            .filter(dataEntryTry -> dataEntryTry.isSuccess())
                                            .map(succeedEntry -> succeedEntry.get())
                                            .collect(Collectors.toList());

                                    Try.run(() -> {
                                        logger.info(String.format("Saving %d entries to WV", dataEntries.size()));
                                        // TODO Batch write and skip version check once WV is ready
                                        WriteContext writeContext = WriteContext.builder().build();
                                        dataEntries.stream()
                                                .map(record -> wvclient.saveOne(record, writeContext)
                                                        .doOnSuccess(writeResultsTry -> {
                                                            if (writeResultsTry.isFailure()) {
                                                                String errMsg =
                                                                        String.format("Fail to save %s to WV", record);
                                                                logger.error(errMsg, writeResultsTry.getCause());
                                                            }
                                                        })
                                                        .subscribe());
                                    });
                                });

                    });
        }
    }

    @Override
    protected void onStartup() {

        if (applicationModules.size() > 0) {
            var startupContext = createContext();

            applicationModules.stream()
                    .peek(m -> logger.info("Start {}", m.toString()))
                    .map(ApplicationModuleData::applicationModule)
                    .forEach(m -> vertx.rxExecuteBlocking(future ->
                            Try.run(() -> m.onStart(startupContext))
                                    .onSuccess((Runnable) future::complete)
                                    .onFailure(future::fail)
                    ).subscribe());
        }
    }

    @Override
    protected Maybe<Object> onStop() throws Exception {

        if (applicationModules.size() > 0) {
            var stopContext = createContext();

            applicationModules.stream()
                    .peek(m -> logger.info("Stopping {}", m.toString()))
                    .map(ApplicationModuleData::applicationModule)
                    .forEach(m -> vertx.rxExecuteBlocking(future ->
                            Try.run(() -> m.onFinish(stopContext))
                                    .onSuccess((Runnable) future::complete)
                                    .onFailure(future::fail)
                    ).subscribe());
        }

        return Maybe.empty();
    }

    @Override
    public Maybe<Object> rxUnRegisterConsumers() {
        eventHandlers.forEach((handler) -> handler.eventBusHandler().unregister());
        return Maybe.just("");
    }

    @Override
    public void registerConsumers(Future<Object> future) {

        Context context = vertx.getOrCreateContext();

        getModuleContext(context)
                .onSuccess((moduleContext) -> {
                    this.moduleContext = moduleContext;
                })
                .onFailure(() -> {
                    future.fail(new IllegalStateException("Fail to build Module Context"));
                });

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

    private Try<ModuleContext> getModuleContext(Context context) {

        return Try.of(() -> {
            ModuleContext.ModuleContextBuilder moduleContextBuilder
                    = new ModuleContext.ModuleContextBuilder(
                    config.getString("deploymentName"),
                    config.getString("provider"),
                    config.getString("moduleName"),
                    config.getString("buildName"),
                    config.getString("appName"),
                    config.getString("jar"),
                    config.getString("deployedAt"));

            return moduleContextBuilder.build();
        });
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

}
