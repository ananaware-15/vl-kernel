package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.js.DnpJsYml;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;

import java.io.FileNotFoundException;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.OPUS_MODULE_DEF_YML;

class JsDefinitionReader implements DnpScanner {

    private final DnpJsYml moduleDefinition;

    /**
     * Construct JsDefinitionReader.
     *
     * @param moduleContext - Module context
     * @param logger        - Context logger
     */
    JsDefinitionReader(ModuleContext moduleContext, ContextLogger logger) {
        this.moduleDefinition = loadModuleDefinition(moduleContext.getDeployedAt(), logger)
                .orElse(new DnpJsYml().withModuleAnnotationData(null));
    }

    @SuppressWarnings({"UnstableApiUsage"})
    @Override
    public Single<List<ScanRecord>> findApplicationModules() {
        return Single.just(moduleDefinition)
                .filter(def -> Objects.nonNull(def.getModuleAnnotationData()))
                .map(DnpJsYml::getModuleAnnotationData)
                .map(modData -> (ScanRecord) new JsModuleScanRecord(modData))
                .map(Collections::singletonList)
                .switchIfEmpty(Single.just(Collections.emptyList()));
    }

    @Override
    public Single<List<ScanRecord>> findEventHandlers() {
        return Single.just(moduleDefinition)
                .map(DnpJsYml::getHandlers)
                .map(infos -> infos.stream()
                        .map(JsEventScanRecord::new)
                        .collect(Collectors.toList()));
    }

    @Override
    public Single<List<ScanRecord>> findMessageHandlers() {
        return Single.just(Collections.emptyList());
    }

    @Override
    public Single<List<ScanRecord>> findConditionHandlers() {
        return Single.just(Collections.emptyList());
    }

    @Override
    public Single<List<ScanRecord>> findTransitionHandlers() {
        return Single.just(Collections.emptyList());
    }

    private Try<DnpJsYml> loadModuleDefinition(String deployedAt, ContextLogger logger) {
        return JsUtils.loadModuleDefinition(deployedAt)
                .onSuccess(def -> logger.info("JavaScript module definition: {}", Json.encode(def).orElse("")))
                .onFailure(ex -> {
                    if (!(ex instanceof FileNotFoundException)) {
                        logger.error("Failed to read application definition file " + OPUS_MODULE_DEF_YML, ex);
                    }
                });
    }
}
