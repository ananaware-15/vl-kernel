package com.tracelink.dnp.sdk.appregister;

import com.tracelink.dnp.sdk.models.moduledef.ModuleInformation;
import com.tracelink.dnp.utils.parser.Json;

public class ModuleScanRecord implements ScanRecord {
    private final ModuleInformation moduleAnnotation;

    ModuleScanRecord(ModuleInformation moduleAnnotation) {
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
