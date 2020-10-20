package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.js.JsTLApplicationModuleInfo;

public class JsModuleScanRecord implements JsScanRecord {

    private final JsTLApplicationModuleInfo moduleAnnotation;

    JsModuleScanRecord(JsTLApplicationModuleInfo moduleAnnotation) {
        this.moduleAnnotation = moduleAnnotation;
    }

    public JsTLApplicationModuleInfo getModuleAnnotation() {
        return moduleAnnotation;
    }
}
