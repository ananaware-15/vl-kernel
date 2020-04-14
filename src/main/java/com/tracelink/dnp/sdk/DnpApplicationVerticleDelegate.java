package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.annotation.TLApplicationModule;
import com.tracelink.dnp.api.annotation.TLHandler;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.handlers.events.DnpEventHandler;
import com.tracelink.dnp.api.module.DnpApplicationModule;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.TLApplicationVerticle.InternalDelegate;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.DnpContextImpl;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.context.worldview.WorldviewClientsCache;
import com.tracelink.dnp.sdk.handlers.events.DnpEventProcessor;
import com.tracelink.dnp.sdk.handlers.events.DnpEventProcessorBuilder;
import com.tracelink.dnp.sdk.module.DnpApplicationModuleHolder;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.collections4.CollectionUtils;

import java.util.List;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.ModuleContext.getModuleContext;

final class DnpApplicationVerticleDelegate extends InternalDelegate {
    private DnpContext startupContext;
    private List<DnpApplicationModuleHolder> appModuleHolders = Lists.newArrayList();
    private List<DnpEventProcessor> eventProcessors = Lists.newArrayList();

    DnpApplicationVerticleDelegate(TLApplicationVerticle parent) {
        super(parent);
        WorldviewClientsCache.getInstance().init(getVertex());
    }

    @Override
    Completable registerEventsAndAppModules(ModuleContext moduleContext, AnnotationProcessor annotationProcessor) {
        JsonObject configMapAsJsonObject = JsonObject.of(moduleContext.getConfigMap());
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withDataspace(configMapAsJsonObject.getString("initialInternalDataSpace"));
        headers.getContext().setAppName(moduleContext.getAppName());

        var initContextResult = getModuleContext()
                .peek(ctx -> startupContext = DnpContextImpl.builder()
                        .withVertx(getVertex())
                        .withConfig(configMapAsJsonObject)
                        .withLogger(defaultLogger)
                        .withEventHeaders(headers)
                        .build())
                .toSingle();

        return initContextResult.map(nothing -> annotationProcessor)
                .doOnSuccess(processor -> processor.setDeployedAt(moduleContext.getDeployedAt()))
                .onErrorResumeNext(ex ->
                        Single.error(new NullPointerException("Failed to create AnnotationProcessor")))
                .flatMap(processor -> registerEventHandlers(processor, moduleContext, configMapAsJsonObject))
                .flatMap(processor -> registerApplicationModules(processor, moduleContext))
                .doOnError(err -> defaultLogger.error("Error While registering Annotation Processor: ", err))
                .ignoreElement();
    }

    private Single<AnnotationProcessor> registerEventHandlers(AnnotationProcessor annotationProcessor,
                                                              ModuleContext moduleContext,
                                                              JsonObject configMapAsJsonObject) {
        return annotationProcessor.findAnnotatedClasses(moduleContext.getJar(),
                parent.getBasePackageForEvents(), TLHandler.class)
                .onErrorReturnItem(Lists.newArrayList())
                .flatMapCompletable(listClasses -> Observable.fromIterable(listClasses)
                        .flatMapCompletable(classHandler ->
                                createAndRegisterProcessor(classHandler, configMapAsJsonObject)
                                        // ignore the error if handlers fail to register
                                        .onErrorComplete()))
                .doOnComplete(() -> defaultLogger.debug("Total Event Handlers registered: {}", eventProcessors.size()))
                .andThen(Single.just(annotationProcessor));
    }

    private Completable createAndRegisterProcessor(Class clazz,
                                                   JsonObject configMapAsJsonObject) {
        return Single.fromCallable(() -> clazz.getDeclaredConstructor().newInstance())
                .map(DnpEventHandler.class::cast)
                .doOnError(ex -> defaultLogger.error(
                        "The class " + clazz.getSimpleName() + " is not a valid event handler", ex))
                .flatMap(handler ->
                        new DnpEventProcessorBuilder()
                                .withEventHandler(handler)
                                .withVertx(getVertex())
                                .withModuleConfig(configMapAsJsonObject)
                                .withThreadPool(parent.threadPool)
                                .withLicensePlate(defaultLogger.getLicensePlate())
                                .build())
                .doOnSuccess(eventProcessors::add)
                .flatMapCompletable(processor -> processor.register(startupContext))
                .doOnError(ex -> defaultLogger.error("failed to register event handler, error: ", ex))
                // ignore error if handler fails to register, we want to keep proceeding
                .onErrorComplete();
    }

    private Single<AnnotationProcessor> registerApplicationModules(AnnotationProcessor annotationProcessor,
                                                                   ModuleContext moduleContext) {
        return annotationProcessor.findAnnotatedClasses(moduleContext.getJar(),
                parent.getBasePackageForHandlers(), TLApplicationModule.class)
                .onErrorReturnItem(Lists.newArrayList())
                .flatMapCompletable(listClasses -> Observable.fromIterable(listClasses)
                        .flatMapCompletable(classHandler ->
                                createModule(classHandler)
                                        .andThen(loadSchemasToCacheRepo(moduleContext, classHandler, defaultLogger))
                                        // ignore the error if modules fails to register or fail to load schemas,
                                        // move to next
                                        .onErrorComplete()))
                .doOnComplete(() ->
                        defaultLogger.debug("Total Application Modules registered: " + appModuleHolders.size()))
                .andThen(Single.just(annotationProcessor));
    }

    private Completable createModule(Class clazz) {
        return Single.fromCallable(() -> clazz.getDeclaredConstructor().newInstance())
                .map(DnpApplicationModule.class::cast)
                .doOnError(ex -> defaultLogger.error(
                        "The class " + clazz.getSimpleName() + " is not a valid application module", ex))
                .map(module -> DnpApplicationModuleHolder.builder().withApplicationModule(module).build())
                .doOnSuccess(appModuleHolders::add)
                .ignoreElement();
    }

    @Override
    Completable onStartup() {
        var initResult = Completable.fromAction(() -> {
            //TODO initialize the s3client and loadSeedData
        });

        if (CollectionUtils.isEmpty(appModuleHolders)) {
            return initResult.doOnComplete(() -> defaultLogger.warn("No application modules to start !!"));
        }

        return initResult.andThen(
                Observable.fromIterable(appModuleHolders)
                        .switchIfEmpty(Observable.empty())
                        .doOnNext(moduleManager -> defaultLogger.info("Starting {}:", moduleManager.toString()))
                        .map(DnpApplicationModuleHolder::getApplicationModule)
                        .flatMapCompletable(module ->
                                RxUtils.rxBlocking(() -> module.onStart(startupContext), parent.threadPool))
                        .doOnError(ex -> defaultLogger.error("Failed to start application module", ex)))
                .doOnComplete(() -> defaultLogger.info("Successfully started all application modules"))
                .andThen(Completable.defer(this::initializePolicyCLient));
    }

    private Completable initializePolicyCLient() {
        if (initialSettings.getEnableAuthz()) {
            return Completable.complete();//TODO add policy check here when the policy client is available
//            return Single.fromCallable(() -> TLPolicyLoader.init(startupContext, getVertex(),
//                    OpaConfigurationConstants.OPA_CLIENT_PORT,
//                    eventHandlers.get(0).getModuleContext().getApplicationId(),
//                    initialSettings.getPolicyLoaderIntervalMs(), defaultLogger))
//                    .flatMapCompletable(TLPolicyLoader::startPolicyLoading);
        } else {
            return Completable.complete();
        }
    }

    @Override
    Completable onStop() {
        if (appModuleHolders.size() > 0 && startupContext != null) {
            return Observable.fromIterable(appModuleHolders)
                    .doOnNext(moduleHolder -> defaultLogger.info("Stopping {}", moduleHolder.toString()))
                    .map(DnpApplicationModuleHolder::getApplicationModule)
                    .flatMapCompletable(module ->
                            RxUtils.rxBlocking(() -> module.onFinish(startupContext), parent.threadPool))
                    .doOnError(ex -> defaultLogger.error("Failed to stop application modules: ", ex))
                    .doOnComplete(() -> defaultLogger.info("Successfully stopped all application modules"));
        }
        return Completable.complete()
                .doOnComplete(() -> defaultLogger.info("No application modules found to stop"));
    }

    @Override
    Completable rxUnRegisterConsumers() {
        /*
         * Remove the schemas of this app from schemaRepo and
         * Remove the WorldviewClient from WorldviewClientCache
         * so that when the updated application is deployed,
         * the updated schemas will be eager-loaded again.
         */

        getModuleContext()
                .onSuccess(mdCtx -> defaultLogger.info("Shutting down app {}, releasing resources ... ",
                        mdCtx.getAppName()))
                //removing schemas
                .peek(mdCtx ->
                        Try.run(() -> SchemasRepo.getInstance(defaultLogger).removeSchemasForApp(mdCtx.getAppName())))
                .onSuccess(mdCtx -> defaultLogger.info("Application {} successfully removed schemas ... ",
                        mdCtx.getAppName()))
                //removing tldb client from cache
                .peek(moduleContext ->
                        WorldviewClientsCache.getInstance().removeWvClientsForApp(moduleContext.getAppName()))
                .onSuccess(mdCtx ->
                        defaultLogger.info("Application {} successfully removed tldb client from cache ... ",
                                mdCtx.getAppName()));

        var unregisterProcessorsCompletable = eventProcessors.stream()
                .peek(eventProcessor -> defaultLogger.debug("Unregistering handler: " + eventProcessor.toString()))
                .map(processor -> processor.unregister(startupContext))
                .collect(Collectors.toList());

        return Completable.merge(unregisterProcessorsCompletable)
                .doOnComplete(() -> defaultLogger.debug("Successfully unregistered event handlers and processors"))
                .doOnError(ex -> defaultLogger.error("Failed to unregister event handlers and processors", ex))
                .onErrorComplete();
    }
}
