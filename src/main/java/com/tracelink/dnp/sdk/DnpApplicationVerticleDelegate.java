package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.TLApplicationVerticle.InternalDelegate;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.DnpContextImpl;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.SchemasRepo;
import com.tracelink.dnp.sdk.handlers.events.DnpBaseEventProcessor;
import com.tracelink.dnp.sdk.module.DnpApplicationModuleHolder;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Observable;
import org.apache.commons.collections4.CollectionUtils;

import java.util.List;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.ModuleContext.getModuleContext;

final class DnpApplicationVerticleDelegate extends InternalDelegate {
    private DnpContext startupContext;
    private List<DnpApplicationModuleHolder> appModuleHolders = Lists.newArrayList();
    private List<DnpBaseEventProcessor> eventProcessors = Lists.newArrayList();

    DnpApplicationVerticleDelegate(TLApplicationVerticle parent) {
        super(parent);
    }

    @Override
    Completable registerEventsAndAppModules(ModuleContext moduleContext, AnnotationProcessor annotationProcessor) {
        return null;
    }

    @Override
    Completable onStartup() {
        var initContextResult = getModuleContext()
                .peek(ctx -> startupContext = DnpContextImpl.builder()
                        .withVertx(getVertex())
                        .withConfig(JsonObject.of(ctx.getConfigMap()))
                        .withLogger(defaultLogger)
                        .withEventHeaders(new HeadersInternalRequestHeaderV2())
                        .build())
                .toSingle();

        if (CollectionUtils.isEmpty(appModuleHolders)) {
            return initContextResult.ignoreElement()
                    .doOnComplete(() -> defaultLogger.warn("No application modules to start !!"));
        }

        return initContextResult.flatMapCompletable(nothing ->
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
                .onSuccess(ign -> defaultLogger.info("Shutting down app, releasing resources ... "))
                //removing schemas
                .peek(mdCtx ->
                        Try.run(() -> SchemasRepo.getInstance(defaultLogger).removeSchemasForApp(mdCtx.getAppName())));
        //TODO removing tldb client from cache
//                .flatMap(moduleContext -> WorldviewClientsCache.getInstance()
//                        .removeWvClientsForApp(moduleContext.getAppName()));

        var unregisterProcessorsCompletable = eventProcessors.stream()
                .peek(eventProcessor -> defaultLogger.debug("Unregistering handler: " + eventProcessor.toString()))
                .map(DnpBaseEventProcessor::unregister)
                .collect(Collectors.toList());

        return Completable.merge(unregisterProcessorsCompletable)
                .doOnComplete(() -> defaultLogger.debug("Successfully unregistered event handlers and processors"))
                .doOnError(ex -> defaultLogger.error("Failed to unregister event handlers and processors", ex))
                .onErrorComplete();
    }
}
