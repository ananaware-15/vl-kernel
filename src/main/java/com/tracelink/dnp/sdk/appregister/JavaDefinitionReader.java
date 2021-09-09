package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.js.ConditionEventHandlerInfo;
import com.tracelink.dnp.sdk.models.js.EventHandler;
import com.tracelink.dnp.sdk.models.js.MessageHandler;
import com.tracelink.dnp.sdk.models.js.ModuleInformation;
import com.tracelink.dnp.sdk.models.js.OpusModuleDefinition;
import com.tracelink.dnp.sdk.models.js.TransitionEventHandlerInfo;
import com.tracelink.dnp.sdk.utils.OpusModuleDefinitionUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import org.apache.commons.lang3.StringUtils;

import java.io.FileNotFoundException;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.OPUS_MODULE_DEF_JSON;

class JavaDefinitionReader extends OpusDefinitionReader {

    /**
     * Construct JavaDefinitionReader.
     *
     * @param moduleContext - Module context
     * @param logger        - Context logger
     */
    JavaDefinitionReader(ModuleContext moduleContext, ContextLogger logger) {
        super(loadModuleDefinition(moduleContext, logger), logger);
    }

    private static OpusModuleDefinition loadModuleDefinition(ModuleContext moduleContext, ContextLogger logger) {
        return loadModuleDefinition(moduleContext.getDeployedAt(), logger)
                .orElse(new OpusModuleDefinition().withModuleInformation(null));
    }

    private static Try<OpusModuleDefinition> loadModuleDefinition(String deployedAt, ContextLogger logger) {
        return loadModuleDefinition(deployedAt)
                .onSuccess(def -> logger.trace("Java module definition: {}", Json.encode(def).orElse("")))
                .onFailure(ex -> {
                    if (!(ex instanceof FileNotFoundException)) {
                        logger.error("Failed to read application definition file " + OPUS_MODULE_DEF_JSON, ex);
                    }
                });
    }

    private static Try<OpusModuleDefinition> loadModuleDefinition(String deployedAt) {
        return OpusModuleDefinitionUtils.loadModuleDefinition(deployedAt,
                OPUS_MODULE_DEF_JSON,
                Json.IMPL::decodeValueRelaxed);
    }

    protected ScanRecord createScanRecord(ModuleInformation moduleInformation) {
        return createScanRecord(moduleInformation.getModuleFileName());
    }

    protected ScanRecord createScanRecord(EventHandler eventHandler) {
        return createScanRecord(eventHandler.getHandler());
    }

    protected ScanRecord createScanRecord(MessageHandler messageHandler) {
        return createScanRecord(messageHandler.getHandler());
    }

    protected ScanRecord createScanRecord(ConditionEventHandlerInfo conditionEventHandler) {
        return createScanRecord(conditionEventHandler.getHandler());
    }

    protected ScanRecord createScanRecord(TransitionEventHandlerInfo transitionEventHandler) {
        return createScanRecord(transitionEventHandler.getHandler());
    }

    private ScanRecord createScanRecord(String classFQN) {
        return Try.ofNullable(classFQN)
                .filter(StringUtils::isNotEmpty)
                .mapTry(Class::forName)
                .map(JavaClassScanRecord::new)
                .getOrElseGet(ex -> {
                    if (StringUtils.isNotEmpty(classFQN)) {
                        logger.error("Failed to find Class for name [" + classFQN + "]", ex);
                    }
                    return null;
                });
    }
}
