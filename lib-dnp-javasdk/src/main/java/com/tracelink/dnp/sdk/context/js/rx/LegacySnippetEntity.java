package com.tracelink.dnp.sdk.context.js.rx;

import com.tracelink.dnp.sdk.graal.ESModuleIO;
import com.tracelink.dnp.sdk.graal.GraalSource;
import com.tracelink.dnp.sdk.polyglot.Language;

import static com.tracelink.dnp.sdk.graal.ESModuleIO.adaptSource;
import static com.tracelink.dnp.sdk.utils.JsUtils.CODE_NAME;
import static java.util.Collections.singletonList;

public class LegacySnippetEntity extends SnippetEntity {

    /**
     * Construct LegacySnippetEntity.
     *
     * @param contents     - Snippet contents
     * @param functionName - Name of function exported by the snippet
     */
    public LegacySnippetEntity(String contents, String functionName) {
        super(Language.JavaScriptLegacy, functionName, () -> {
            String adapted = adaptSource(contents, singletonList(functionName))
                    .map(ESModuleIO.AdaptSourceResult::getCharacters)
                    .orElse("");

            return GraalSource.builder()
                    .withName(CODE_NAME)
                    .withCharacters(adapted)
                    .withCached(true)
                    .withInternal(true)
                    .withExports(singletonList(functionName))
                    .build();
        });
    }
}
