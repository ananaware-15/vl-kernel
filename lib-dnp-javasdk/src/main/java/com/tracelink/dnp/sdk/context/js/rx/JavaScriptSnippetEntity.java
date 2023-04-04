package com.tracelink.dnp.sdk.context.js.rx;

import com.tracelink.dnp.sdk.polyglot.Language;
import com.tracelink.dnp.sdk.polyglot.PolyglotSource;
import com.tracelink.dnp.sdk.polyglot.js.JavaScriptFileAdapter;

import static java.util.Collections.singletonList;

public class JavaScriptSnippetEntity extends SnippetEntity {

    /**
     * Construct JavaScriptSnippetEntity.
     *
     * @param contents     - Snippet contents
     * @param functionName - Name of function exported by the snippet
     */
    public JavaScriptSnippetEntity(String contents, String functionName) {
        super(Language.JavaScript, functionName, () -> {
            JavaScriptFileAdapter fileAdapter = new JavaScriptFileAdapter();
            String adapted = fileAdapter.adaptFile(contents, singletonList(functionName)).getContent();
            return PolyglotSource.builder()
                    .withLanguage(Language.JavaScript)
                    .withCharacters(adapted)
                    .withCached(false)
                    .withInternal(true)
                    .withExports(singletonList(functionName))
                    .build();
        });
    }
}
