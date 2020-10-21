package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.js.ModuleAnnotationData;

public class JsModuleScanRecord implements JsScanRecord {

    private final ModuleAnnotationData moduleAnnotation;

    JsModuleScanRecord(ModuleAnnotationData moduleAnnotation) {
        this.moduleAnnotation = moduleAnnotation;
    }

    public ModuleAnnotationData getModuleAnnotation() {
        return moduleAnnotation;
    }
}
