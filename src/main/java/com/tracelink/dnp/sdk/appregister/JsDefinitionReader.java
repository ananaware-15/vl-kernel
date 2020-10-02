package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.js.DnpJsYml;
import com.tracelink.dnp.sdk.utils.JsUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;

import java.io.FileNotFoundException;
import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.OPUS_MODULE_DEF_YML;

class JsDefinitionReader implements DnpScanner {

    private final ModuleContext moduleContext;
    private final ContextLogger logger;
    private DnpJsYml moduleDefinition;

    /**
     * Construct JsDefinitionReader.
     *
     * @param moduleContext - Module context
     * @param logger        - Context logger
     */
    JsDefinitionReader(ModuleContext moduleContext, ContextLogger logger) {
        this.moduleContext = moduleContext;
        this.logger = logger;
    }

    @Override
    public Single<List<ScanRecord>> findApplicationModules() {
        return moduleDefinition()
                .map(DnpJsYml::getModuleAnnotationData)
                .map(mod -> Collections.singletonList(new JsModuleScanRecord(mod)));
    }

    @Override
    public Single<List<ScanRecord>> findEventHandlers() {
        return moduleDefinition()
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

    private Single<DnpJsYml> moduleDefinition() {
        return Try.ofNullable(moduleDefinition)
                .toSingle()
                .onErrorResumeNext(ex -> JsUtils.loadModuleDefinition(moduleContext.getDeployedAt())
                        .doOnSuccess(def -> moduleDefinition = def))
                .onErrorResumeNext(ex -> ex instanceof FileNotFoundException
                        ? Single.just(new DnpJsYml())
                        : Single.error(ex))
                .doOnError(ex -> logger.error("Failed to read application definition from "
                        + OPUS_MODULE_DEF_YML, ex));
    }
}
