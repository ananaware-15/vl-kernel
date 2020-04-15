package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.ApplicationModule;
import com.tracelink.dnp.api.TLEventHandler;
import com.tracelink.dnp.api.TLEventHandlerReactive;
import com.tracelink.dnp.api.annotation.TLApplicationModule;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.Clients;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.secret.rx.SecretClientRx;
import com.tracelink.dnp.sdk.TLApplicationVerticle.InternalDelegate;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.authzclient.opa.OpaConfigurationConstants;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.context.DefaultClients;
import com.tracelink.dnp.sdk.context.DefaultContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.database.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.events.TLEventProcessor;
import com.tracelink.dnp.sdk.events.impl.EventHandlerData;
import com.tracelink.dnp.sdk.events.impl.EventHandlerData.EventHandlerDataBuilder;
import com.tracelink.dnp.sdk.models.ApplicationModuleData;
import com.tracelink.dnp.sdk.models.ApplicationModuleData.ApplicationModuleDataBuilder;
import com.tracelink.dnp.sdk.smclient.SMClientManger;
import com.tracelink.dnp.sdk.utils.EventUtils;
import com.tracelink.dnp.sdk.utils.VerticleHelper;
import com.tracelink.dnp.sm.VaultClient;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.eventbus.MessageConsumer;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.ModuleContext.getModuleContext;

final class LegacyApplicationVerticleDelegate extends InternalDelegate {
    private List<EventHandlerData> eventHandlers = Lists.newArrayList();
    private List<ApplicationModuleData> applicationModules = Lists.newArrayList();
    Context startupContext;
    private List<TLEventProcessor> processorList = new ArrayList<>();

    LegacyApplicationVerticleDelegate(TLApplicationVerticle parent) {
        super(parent);
        WorldviewClientsCache.getInstance().init(getVertex());
    }

    private Single<Context> createContext() {
        EventUtils eventUtils = new EventUtils(getVertex(), defaultLogger);
        return getModuleContext()
                .map(moduleContext -> new VerticleHelper(defaultLogger, getVertex(), initialSettings)
                        .getDatabase(moduleContext.getAppName()))
                .toSingle()
                .map(db -> {
                    var clients = eventUtils.createClients(initialSettings.getInternalHeader(), db, defaultLogger);
                    return getDefaultContext(clients);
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
                    .map(this::initialSecretClientRx)
                    .flatMapCompletable(startupContext -> Observable.fromIterable(applicationModules)
                            .switchIfEmpty(Observable.empty())
                            .doOnNext(applicationModuleData -> defaultLogger.info("Starting {}:",
                                    applicationModuleData.toString()))
                            .map(ApplicationModuleData::applicationModule)
                            .flatMapCompletable(applicationModule -> RxUtils.rxBlocking(() ->
                                    applicationModule.onStart(startupContext), parent.threadPool))
                            .doOnError(ex -> defaultLogger.error("Failed to start application module", ex)))
                    .doOnComplete(() -> defaultLogger.info("Successfully started all application modules"));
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
                .map(Object::toString).orElse(null);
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
                .flatMap(moduleContext -> {
                    SchemasRepo schemasRepo = SchemasRepo.getInstance(defaultLogger);
                    if (schemasRepo != null) {
                        return schemasRepo.removeSchemasForApp(moduleContext.getAppName())
                                .map(() -> moduleContext);
                    } else {
                        return Try.success(moduleContext);
                    }
                })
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
}
