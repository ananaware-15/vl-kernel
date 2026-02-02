package com.tracelink.dnp.sdk.handlers;

import com.google.common.collect.Lists;
import com.tracelink.dnp.polyglot.ApplicationEntity;
import com.tracelink.dnp.polyglot.Language;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.models.moduledef.HandlerInfo;

import java.util.List;

public class JavaScriptHandlerEntity<T> extends ApplicationEntity<T> {

    private final String loggerName;

    /**
     * Construct JavaScriptEventApplicationEntity.
     *
     * @param moduleContext  - Module context, for the deployment location
     * @param handlerInfo    - JavaScript handler info
     * @param defaultExports - Functions to export from file if "exports" section is missing
     * @param responseType   - Response type class
     */
    public JavaScriptHandlerEntity(ModuleContext moduleContext,
                                   HandlerInfo<?> handlerInfo,
                                   List<String> defaultExports,
                                   Class<T> responseType) {
        super(Language.JavaScript, handlerInfo.getHandler(), moduleContext.getDeployedAt(),
                handlerInfo.getHandler(), defaultExports, responseType);
        this.loggerName = createLoggerName(handlerInfo);
    }

    public String getLoggerName() {
        return loggerName;
    }

    private static String createLoggerName(HandlerInfo<?> handlerInfo) {
        String handler = handlerInfo.getHandler().startsWith("/")
                ? handlerInfo.getHandler().substring(1)
                : handlerInfo.getHandler();

        List<String> parts = Lists.newArrayList(handler.split("/"));
        parts.add(0, "js");

        int lastIdx = parts.size() - 1;
        parts.set(lastIdx, parts.get(lastIdx).replace(".js", ""));
        return String.join(".", parts);
    }
}
