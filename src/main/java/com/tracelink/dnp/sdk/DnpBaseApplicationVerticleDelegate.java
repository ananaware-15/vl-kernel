package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.TLApplicationVerticle.InternalDelegate;
import com.tracelink.dnp.sdk.authzclient.policy.TLPolicyLoader;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.handlers.events.TLEventProcessor;
import com.tracelink.dnp.sdk.module.common.TLApplicationModuleHolder;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.collections4.CollectionUtils;

import java.util.List;
import java.util.stream.Collectors;

abstract class DnpBaseApplicationVerticleDelegate extends InternalDelegate {
    TLContext startupContext;
    protected List<TLApplicationModuleHolder> appModuleHolders = Lists.newArrayList();
    protected List<TLEventProcessor> eventProcessors = Lists.newArrayList();

    enum Type {
        Dnp,
        DnpRx,
        DnpJs
    }

    DnpBaseApplicationVerticleDelegate(TLApplicationVerticle parent) {
        super(parent);
    }

    protected abstract Type getType();

    protected abstract Maybe<TLContext> createStartupContext(ModuleContext moduleContext,
                                                             JsonObject configMapAsJsonObject);

    HeadersInternalRequestHeaderV2 createStartupHeaders(ModuleContext moduleContext,
                                                        JsonObject configMapAsJsonObject) {
        HeadersInternalRequestHeaderV2 headers = new HeadersInternalRequestHeaderV2()
                .withLicensePlate(defaultLogger.getLicensePlate())
                .withDataspace(configMapAsJsonObject.getString("initialOutboundDataSpace"));
        headers.getContext()
                .withAppName(moduleContext.getAppName())
                .withOwnerId(configMapAsJsonObject.getString("initialOwner"))
                .withAuthzToken("");
        return headers;
    }

    @Override
    Completable registerEventsAndAppModules(ModuleContext moduleContext,
                                            List<Class> handlersClasses,
                                            List<Class> modulesClasses) {
        JsonObject configMapAsJsonObject = JsonObject.of(moduleContext.getConfigMap());
        return registerApplicationModules(parent.moduleContext, modulesClasses)
                .andThen(createStartupContext(moduleContext, configMapAsJsonObject))
                .doOnSuccess(ctx -> startupContext = ctx)
                .ignoreElement()
                .andThen(registerEventHandlers(configMapAsJsonObject, handlersClasses))
                .doOnError(err -> defaultLogger.error("Error While registering " + getType()
                        + " handlers or modules: ", err));
    }

    protected Completable registerEventHandlers(JsonObject configMapAsJsonObject,
                                                List<Class> handlersClasses) {
        return Single.just(handlersClasses)
                .flatMapCompletable(listClasses -> Observable.fromIterable(listClasses)
                        .flatMapCompletable(classHandler ->
                                createAndRegisterProcessor(classHandler, configMapAsJsonObject)
                                        // ignore the error if handlers fail to register
                                        .onErrorComplete()))
                .doOnComplete(() -> defaultLogger.debug("Total {} Event Handlers registered: {}",
                        getType(), eventProcessors.size()));
    }

    private Completable createAndRegisterProcessor(Class clazz, JsonObject configMapAsJsonObject) {
        return createProcessor(clazz, configMapAsJsonObject)
                .doOnSuccess(eventProcessors::add)
                .flatMapCompletable(processor -> processor.register(startupContext))
                .doOnError(ex -> defaultLogger.error("failed to register " + getType()
                        + " event handler, error: ", ex))
                // ignore error if handler fails to register, we want to keep proceeding
                .onErrorComplete();
    }

    abstract Single<TLEventProcessor> createProcessor(Class clazz, JsonObject configMapAsJsonObject);

    protected Completable registerApplicationModules(ModuleContext moduleContext, List<Class> modulesClasses) {
        return Single.just(modulesClasses)
                .flatMapCompletable(listClasses -> Observable.fromIterable(listClasses)
                        .flatMapCompletable(appModuleClass ->
                                createModule(appModuleClass)
                                        .map(appModuleHolders::add)
                                        .ignoreElement()
                                        //createModule(classHandler)
                                        .andThen(loadSchemasToCacheRepo(moduleContext, appModuleClass, defaultLogger))
                                        // ignore the error if modules fails to register or fail to load schemas,
                                        // move to next
                                        .onErrorComplete()))
                .doOnComplete(() ->
                        defaultLogger.debug("Total {} Application Modules registered: {}",
                                getType(), appModuleHolders.size()));
    }

    protected abstract Single<TLApplicationModuleHolder> createModule(Class clazz);

    @Override
    Completable onStartup() {
        if (CollectionUtils.isEmpty(appModuleHolders)) {
            defaultLogger.info("No {} application modules found to start", getType());
            return Completable.complete();
        }

        var appStarters = appModuleHolders.stream()
                .peek(moduleHolder -> defaultLogger.info("Starting {}", moduleHolder.toString()))
                .map(moduleHolder ->
                        startModule(moduleHolder)
                                .doOnError(ex -> defaultLogger.error("Failed to start " + getType()
                                        + " application module", ex))
                                .onErrorComplete())
                .collect(Collectors.toList());

        return Completable.merge(appStarters)
                .andThen(Completable.defer(TLPolicyLoader::initializePolicyMapFromOpa))
                .doOnComplete(() -> defaultLogger.info("Successfully started all {} application modules", getType()));
    }

    @Override
    Completable onStop() {
        if (appModuleHolders.size() > 0 && startupContext != null) {
            return Observable.fromIterable(appModuleHolders)
                    .doOnNext(moduleHolder -> defaultLogger.info("Stopping {}", moduleHolder.toString()))
                    .flatMapCompletable(this::stopModule)
                    .doOnError(ex -> defaultLogger.error(
                            "Failed to stop " + getType() + " application module", ex))
                    .onErrorComplete()
                    .doOnComplete(() -> {
                        defaultLogger.info("Successfully stopped all {} application modules",
                                getType());
                        defaultLogger.info("Application Module List size before getting cleared: {}",
                                appModuleHolders.size());
                        appModuleHolders.clear();
                        defaultLogger.info("Application Module size after getting cleared: {}",
                                appModuleHolders.size());
                    });
        }
        return Completable.complete()
                .doOnComplete(() -> defaultLogger.info("No {} application modules found to stop", getType()));
    }

    @Override
    Completable rxUnRegisterConsumers() {
        /*
         * Unregister processors.
         */

        var unregisterProcessorsCompletable = eventProcessors.stream()
                .map(processor -> processor.unregister(startupContext))
                .collect(Collectors.toList());

        return Completable.merge(unregisterProcessorsCompletable)
                .andThen(Completable.fromAction(() -> {
                    defaultLogger.info("Processor List size before getting cleared: {}", eventProcessors.size());
                    eventProcessors.clear();
                    defaultLogger.info("Processor List size after getting cleared: {}", eventProcessors.size());
                }))
                .doOnComplete(() ->
                        defaultLogger.debug("Successfully unregistered {} event handlers and processors", getType()))
                .doOnError(ex -> defaultLogger.error("Failed to unregister " + getType()
                        + " event handlers and processors", ex))
                .onErrorComplete();
    }

    private Completable startModule(TLApplicationModuleHolder moduleHolder) {
        return RxUtils.rxBlocking(() -> moduleHolder.onStart(startupContext), TLBaseVerticle.threadPool);
    }

    private Completable stopModule(TLApplicationModuleHolder moduleHolder) {
        return RxUtils.rxBlocking(() -> moduleHolder.onFinish(startupContext), TLBaseVerticle.threadPool);
    }
}
