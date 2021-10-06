package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.js.ModuleInformation;
import com.tracelink.dnp.utils.parser.Json;

public class JsModuleScanRecord implements JsScanRecord {
    private final ModuleInformation moduleAnnotation;

    JsModuleScanRecord(ModuleInformation moduleAnnotation) {
        this.moduleAnnotation = moduleAnnotation;
    }

    public ModuleInformation getModuleAnnotation() {
        return moduleAnnotation;
    }

    @Override
    public String toString() {
        return Json.encode(moduleAnnotation).orElse("{}");
    }
}
