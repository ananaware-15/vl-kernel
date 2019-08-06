package com.tracelink.tde.sdk;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.utils.ResourceUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.tde.api.ApplicationModule;
import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.TLEventHandlerReactive;
import com.tracelink.tde.api.annotation.TLApplicationModule;
import com.tracelink.tde.api.annotation.TLHandler;
import com.tracelink.tde.api.context.AWSClient;
import com.tracelink.tde.api.context.Clients;
import com.tracelink.tde.api.database.Database;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.sdk.annotations.AnnotationProcessor;
import com.tracelink.tde.sdk.awsclient.TLAwsRegistry;
import com.tracelink.tde.sdk.context.DefaultClients;
import com.tracelink.tde.sdk.context.DefaultContext;
import com.tracelink.tde.sdk.context.ModuleContext;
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
import org.apache.commons.io.IOUtils;

import java.nio.charset.Charset;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class TLApplicationVerticle extends TLBaseVerticle {
    private Logger logger = LoggerFactory.getLogger(TLApplicationVerticle.class);

    private AnnotationProcessor annotationProcessor;
    private List<EventHandlerData> eventHandlers = Lists.newArrayList();
    private List<ApplicationModuleData> applicationModules = Lists.newArrayList();
    private TLEventProcessorFactory eventProcessorFactory;
    private ModuleContext moduleContext;
    private SchemasRepo schemasRepo;
    public static final String SCHEMAS_DIR_TYPES = "/schemas/types";
    public static final String SCHEMAS_DIR_RELATIONSHIPS = "/schemas/relationships";
    public static final List<String> SCHEMA_DIRS = Lists.newArrayList(SCHEMAS_DIR_TYPES, SCHEMAS_DIR_RELATIONSHIPS);

    @Override
    protected String getVerticleName() {
        return null;
    }

    private com.tracelink.tde.api.context.Context createContext() {

        WorldviewClientsCache.getInstance().init(vertx);
        TLEventClient tlEventClient = new TLEventClient(vertx, PrefixLookupRegistry.getPrefixLookupManager());
        AWSClient awsClient = TLAwsRegistry.getClient();
        Database worldview = new WorldviewDatabaseImpl(vertx);
        Clients clients = new DefaultClients(tlEventClient, awsClient, worldview);

        Map<String, Object> moduleConfigMap = Try.ofNullable(config)
                .map(c -> c.getJsonObject("moduleConfigMap"))
                .filter(Objects::nonNull)
                .map(jsonObject -> jsonObject.mapTo(Map.class))
                .orElse(Maps.newHashMap());

        return new DefaultContext(clients, moduleConfigMap);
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

        Context context = vertx.getOrCreateContext();

        getModuleContext(context)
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
