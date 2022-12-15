package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.annotations.AnnotationProcessor;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.moduledef.ModuleInformation;
import com.tracelink.dnp.sdk.models.moduledef.OpusModuleDefinition;
import com.tracelink.dnp.sdk.utils.OpusModuleDefinitionUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.util.List;
import java.util.Optional;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.OPUS_MODULE_DEF_JSON;

class JavaDefinitionReader extends OpusDefinitionReader {

    private DnpScanner deprecatedScanner = null;

    /**
     * Construct JavaDefinitionReader.
     *
     * @param moduleContext       - Module context
     * @param logger              - Context logger
     * @param annotationProcessor - Annotation processor
     * @param basePackageName     - Base package name
     */
    JavaDefinitionReader(ModuleContext moduleContext,
                         ContextLogger logger,
                         AnnotationProcessor annotationProcessor,
                         String basePackageName) {
        super(loadModuleDefinition(moduleContext, logger), logger, ModuleStyle.RX, HandlerStyle.RX);

        if (moduleDefinition.getModelDefinitionVersion() == 0) {
            // Old file version, need to use the annotation scanner instead
            deprecatedScanner = new JavaAnnotationScanner(moduleContext, annotationProcessor, basePackageName, logger);
        }
    }

    @Override
    public Single<List<ScanRecord>> findApplicationModules() {
        return Optional.ofNullable(deprecatedScanner)
                .map(DnpScanner::findApplicationModules)
                .orElse(super.findApplicationModules());
    }

    @Override
    public Single<List<ScanRecord>> findEventHandlers() {
        return Optional.ofNullable(deprecatedScanner)
                .map(DnpScanner::findEventHandlers)
                .orElse(super.findEventHandlers());
    }

    @Override
    public Single<List<ScanRecord>> findMessageHandlers() {
        return Optional.ofNullable(deprecatedScanner)
                .map(DnpScanner::findMessageHandlers)
                .orElse(super.findMessageHandlers());
    }

    @Override
    public Single<List<ScanRecord>> findConditionHandlers() {
        return Optional.ofNullable(deprecatedScanner)
                .map(DnpScanner::findConditionHandlers)
                .orElse(super.findConditionHandlers());
    }

    @Override
    public Single<List<ScanRecord>> findTransitionHandlers() {
        return Optional.ofNullable(deprecatedScanner)
                .map(DnpScanner::findTransitionHandlers)
                .orElse(super.findTransitionHandlers());
    }

    @Override
    public Single<List<ScanRecord>> findErrorMessageHandlers() {
        return Optional.ofNullable(deprecatedScanner)
                .map(DnpScanner::findErrorMessageHandlers)
                .orElse(super.findErrorMessageHandlers());
    }

    @Override
    protected ScanRecord createScanRecord(ModuleInformation moduleInformation) {
        if (StringUtils.isEmpty(moduleInformation.getModuleFileName())) {
            return null;
        }
        return super.createScanRecord(moduleInformation);
    }

    private static OpusModuleDefinition loadModuleDefinition(ModuleContext moduleContext, ContextLogger logger) {
        return loadModuleDefinition(moduleContext.getDeployedAt(), logger)
                .orElse(new OpusModuleDefinition().withModuleInformation(null));
    }

    private static Try<OpusModuleDefinition> loadModuleDefinition(String deployedAt, ContextLogger logger) {
        deployedAt = StringUtils.defaultString(deployedAt,
                PropertiesUtils.isLocal() ? "./target/generated-resources" : StringUtils.EMPTY);

        return loadModuleDefinition(deployedAt)
                .onSuccess(def -> logger.trace("Java module definition: {}", Json.encode(def).orElse("")))
                .onFailure(ex -> logger.error("Failed to read application definition file "
                        + OPUS_MODULE_DEF_JSON, ex));
    }

    private static Try<OpusModuleDefinition> loadModuleDefinition(String deployedAt) {
        return OpusModuleDefinitionUtils.loadModuleDefinition(deployedAt,
                OPUS_MODULE_DEF_JSON,
                Json.IMPL::decodeValueRelaxed);
    }
}
