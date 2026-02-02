package com.tracelink.dnp.sdk.module.js;

import com.tracelink.dnp.polyglot.ApplicationEntity;
import com.tracelink.dnp.polyglot.Language;
import com.tracelink.dnp.sdk.context.ModuleContext;

import java.util.List;

public class JavaScriptAppModuleEntity extends ApplicationEntity<String> {

    /**
     * Construct JavaScriptAppModuleEntity.
     *
     * @param moduleContext  - Module context
     * @param moduleFilename - Source file name
     * @param defaultExports - Functions to export from file if "exports" section is missing
     */
    public JavaScriptAppModuleEntity(ModuleContext moduleContext,
                                     String moduleFilename,
                                     List<String> defaultExports) {
        super(Language.JavaScript, moduleFilename, moduleContext.getDeployedAt(), moduleFilename,
                defaultExports, String.class);
    }

    @Override
    public String decodeResponse(String response) {
        return response;
    }
}
