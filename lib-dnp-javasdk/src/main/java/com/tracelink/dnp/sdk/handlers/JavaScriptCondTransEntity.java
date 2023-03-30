package com.tracelink.dnp.sdk.handlers;

import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.moduledef.HandlerInfo;

import java.util.List;

public class JavaScriptCondTransEntity extends JavaScriptHandlerEntity<Boolean> {

    /**
     * Construct JavaScriptCondTransEntity.
     *
     * @param moduleContext  - Module context, for the deployment location
     * @param handlerInfo    - JavaScript handler info
     * @param defaultExports - Functions to export from file if "exports" section is missing
     */
    public JavaScriptCondTransEntity(ModuleContext moduleContext,
                                     HandlerInfo<?> handlerInfo,
                                     List<String> defaultExports) {
        super(moduleContext, handlerInfo, defaultExports, Boolean.class);
    }

    @Override
    public Boolean decodeResponse(String response) {
        return Boolean.valueOf(response);
    }
}
