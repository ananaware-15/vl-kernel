package com.tracelink.dnp.sdk.context.worldview.extensible;

import com.google.common.collect.Lists;
import com.tracelink.dnp.polyglot.ApplicationEntity;
import com.tracelink.dnp.polyglot.Language;
import com.tracelink.dnp.sdk.context.ModuleContext;

import java.util.List;

/**
 * Polyglot application entity used to execute JavaScript custom persister
 * exports.
 */
public class JavaScriptCustomPersisterEntity extends ApplicationEntity<String> {
    private static final List<String> DEFAULT_EXPORTS =
            Lists.newArrayList("getObject", "putObject", "search");

    /**
     * Creates a JavaScript application entity for the configured persister
     * script.
     *
     * @param moduleContext the owning module context
     * @param persisterPath the JavaScript file path relative to the module
     */
    public JavaScriptCustomPersisterEntity(ModuleContext moduleContext, String persisterPath) {
        super(Language.JavaScript,
                persisterPath,
                moduleContext.getDeployedAt(),
                persisterPath,
                DEFAULT_EXPORTS,
                String.class);
    }

    /**
     * Returns the raw JavaScript response for later decoding by the adapter.
     *
     * @param response the raw JavaScript response
     * @return the unchanged response payload
     */
    @Override
    public String decodeResponse(String response) {
        return response;
    }
}
