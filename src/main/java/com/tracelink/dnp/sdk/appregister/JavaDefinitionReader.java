package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.js.ModuleInformation;
import com.tracelink.dnp.sdk.models.js.OpusModuleDefinition;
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
        super(loadModuleDefinition(moduleContext, logger), logger, ModuleStyle.RX, HandlerStyle.RX);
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
}
