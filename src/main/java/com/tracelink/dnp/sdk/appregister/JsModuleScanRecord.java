package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.js.DnpJsYml;

public class JsModuleScanRecord implements ScanRecord {

    private final DnpJsYml.JsTLApplicationModuleAnnotation moduleAnnotation;

    JsModuleScanRecord(DnpJsYml.JsTLApplicationModuleAnnotation moduleAnnotation) {
        this.moduleAnnotation = moduleAnnotation;
    }

    public DnpJsYml.JsTLApplicationModuleAnnotation getModuleAnnotation() {
        return moduleAnnotation;
    }
}
