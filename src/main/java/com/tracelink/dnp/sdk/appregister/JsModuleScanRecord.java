package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.js.ModuleInformation;

public class JsModuleScanRecord implements JsScanRecord {

    private final ModuleInformation moduleAnnotation;

    JsModuleScanRecord(ModuleInformation moduleAnnotation) {
        this.moduleAnnotation = moduleAnnotation;
    }

    public ModuleInformation getModuleAnnotation() {
        return moduleAnnotation;
    }
}
