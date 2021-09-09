package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.js.ModuleInformation;
import com.tracelink.dnp.utils.parser.Json;
import org.apache.commons.lang3.StringUtils;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_JS_APP_MODULE;

public class JsModuleScanRecord implements JsScanRecord {
    private final ModuleInformation moduleAnnotation;

    JsModuleScanRecord(ModuleInformation moduleAnnotation) {
        this.moduleAnnotation = moduleAnnotation;
        moduleAnnotation.setModuleFileName(
                StringUtils.defaultIfEmpty(moduleAnnotation.getModuleFileName(), DEFAULT_JS_APP_MODULE));
    }

    public ModuleInformation getModuleAnnotation() {
        return moduleAnnotation;
    }

    @Override
    public String toString() {
        return Json.encode(moduleAnnotation).orElse("{}");
    }
}
