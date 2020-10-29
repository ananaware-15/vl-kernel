package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.js.OpusModuleDefinition;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import org.apache.commons.collections4.CollectionUtils;

import java.io.FileNotFoundException;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.OPUS_MODULE_DEF_YML;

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

    @SuppressWarnings({"UnstableApiUsage"})
    @Override
    public Single<List<ScanRecord>> findApplicationModules() {
        return Single.just(moduleDefinition)
                .filter(def -> Objects.nonNull(def.getModuleInformation()))
                .map(OpusModuleDefinition::getModuleInformation)
                .map(modData -> (ScanRecord) new JsModuleScanRecord(modData))
                .map(Collections::singletonList)
                .switchIfEmpty(Single.just(Collections.emptyList()));
    }

    @Override
    public Single<List<ScanRecord>> findEventHandlers() {
        return Single.just(moduleDefinition)
                .map(moduleInfo -> moduleInfo.getHandlersInformation().getEventHandlers())
                .map(infos -> infos.stream()
                        .map(JsEventScanRecord::new)
                        .collect(Collectors.toList()));
    }

    @Override
    public Single<List<ScanRecord>> findMessageHandlers() {
        return Single.just(moduleDefinition)
                .map(moduleInfo -> moduleInfo.getHandlersInformation().getMessageHandlers())
                .filter(CollectionUtils::isNotEmpty)
                .map(info -> info.stream()
                        .map(messageHandlerInfo -> (ScanRecord) new JsMessageScanRecord(messageHandlerInfo))
                        .collect(Collectors.toList()))
                .switchIfEmpty(Single.just(Collections.emptyList()));
    }

    @Override
    public Single<List<ScanRecord>> findConditionHandlers() {
        return Single.just(moduleDefinition)
                .map(moduleInfo -> moduleInfo.getHandlersInformation().getConditionEventHandlers())
                .filter(CollectionUtils::isNotEmpty)
                .map(info -> info.stream()
                        .map(conditionHandlerInfo -> (ScanRecord) new JsConditionEventScanRecord(conditionHandlerInfo))
                        .collect(Collectors.toList()))
                .switchIfEmpty(Single.just(Collections.emptyList()));
    }

    @Override
    public Single<List<ScanRecord>> findTransitionHandlers() {
        return Single.just(moduleDefinition)
                .map(moduleInfo -> moduleInfo.getHandlersInformation().getTransitionEventHandlers())
                .filter(CollectionUtils::isNotEmpty)
                .map(info -> info.stream()
                        .map(conditionHandlerInfo -> (ScanRecord) new JsTransitionEventScanRecord(conditionHandlerInfo))
                        .collect(Collectors.toList()))
                .switchIfEmpty(Single.just(Collections.emptyList()));
    }

    private Try<OpusModuleDefinition> loadModuleDefinition(String deployedAt, ContextLogger logger) {
        return JsUtils.loadModuleDefinition(deployedAt)
                .onSuccess(def -> logger.info("JavaScript module definition: {}", Json.encode(def).orElse("")))
                .onFailure(ex -> {
                    if (!(ex instanceof FileNotFoundException)) {
                        logger.error("Failed to read application definition file " + OPUS_MODULE_DEF_YML, ex);
                    }
                });
    }
}
