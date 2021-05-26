package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.js.OpusModuleDefinition;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.apache.commons.collections4.CollectionUtils;

import java.io.FileNotFoundException;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.OPUS_MODULE_DEF_YML;

@SuppressWarnings("UnstableApiUsage")
class JsDefinitionReader implements DnpScanner {

    private final OpusModuleDefinition moduleDefinition;

    /**
     * Construct JsDefinitionReader.
     *
     * @param moduleContext - Module context
     * @param logger        - Context logger
     */
    JsDefinitionReader(ModuleContext moduleContext, ContextLogger logger) {
        this.moduleDefinition = loadModuleDefinition(moduleContext.getDeployedAt(), logger)
                .orElse(new OpusModuleDefinition().withModuleInformation(null));
    }

    @Override
    public Single<List<ScanRecord>> findApplicationModules() {
        return Maybe.just(moduleDefinition)
                .flatMap(moduleInfo -> Maybe.fromCallable(moduleInfo::getModuleInformation))
                .map(modData -> (ScanRecord) new JsModuleScanRecord(modData))
                .map(Collections::singletonList)
                .switchIfEmpty(Single.just(Collections.emptyList()));
    }

    @Override
    public Single<List<ScanRecord>> findEventHandlers() {
        return Maybe.just(moduleDefinition)
                .flatMap(moduleInfo -> Maybe.fromCallable(moduleInfo::getHandlersInformation))
                .flatMap(handlers -> Maybe.fromCallable(handlers::getEventHandlers))
                .filter(CollectionUtils::isNotEmpty)
                .map(infos -> infos.stream()
                        .distinct()
                        .map(info -> (ScanRecord) new JsEventScanRecord(info))
                        .collect(Collectors.toList()))
                .switchIfEmpty(Single.just(Collections.emptyList()));
    }

    @Override
    public Single<List<ScanRecord>> findMessageHandlers() {
        return Maybe.just(moduleDefinition)
                .flatMap(moduleInfo -> Maybe.fromCallable(moduleInfo::getHandlersInformation))
                .flatMap(handlers -> Maybe.fromCallable(handlers::getMessageHandlers))
                .filter(CollectionUtils::isNotEmpty)
                .map(infos -> infos.stream()
                        .distinct()
                        .map(info -> (ScanRecord) new JsMessageScanRecord(info))
                        .collect(Collectors.toList()))
                .switchIfEmpty(Single.just(Collections.emptyList()));
    }

    @Override
    public Single<List<ScanRecord>> findConditionHandlers() {
        return Maybe.just(moduleDefinition)
                .flatMap(moduleInfo -> Maybe.fromCallable(moduleInfo::getHandlersInformation))
                .flatMap(handlers -> Maybe.fromCallable(handlers::getConditionEventHandlers))
                .filter(CollectionUtils::isNotEmpty)
                .map(infos -> infos.stream()
                        .distinct()
                        .map(info -> (ScanRecord) new JsConditionEventScanRecord(info))
                        .collect(Collectors.toList()))
                .switchIfEmpty(Single.just(Collections.emptyList()));
    }

    @Override
    public Single<List<ScanRecord>> findTransitionHandlers() {
        return Maybe.just(moduleDefinition)
                .flatMap(moduleInfo -> Maybe.fromCallable(moduleInfo::getHandlersInformation))
                .flatMap(handlers -> Maybe.fromCallable(handlers::getTransitionEventHandlers))
                .filter(CollectionUtils::isNotEmpty)
                .map(infos -> infos.stream()
                        .distinct()
                        .map(info -> (ScanRecord) new JsTransitionEventScanRecord(info))
                        .collect(Collectors.toList()))
                .switchIfEmpty(Single.just(Collections.emptyList()));
    }

    private Try<OpusModuleDefinition> loadModuleDefinition(String deployedAt, ContextLogger logger) {
        return JsUtils.loadModuleDefinition(deployedAt)
                .onSuccess(def -> logger.trace("JavaScript module definition: {}", Json.encode(def).orElse("")))
                .onFailure(ex -> {
                    if (!(ex instanceof FileNotFoundException)) {
                        logger.error("Failed to read application definition file " + OPUS_MODULE_DEF_YML, ex);
                    }
                });
    }
}
