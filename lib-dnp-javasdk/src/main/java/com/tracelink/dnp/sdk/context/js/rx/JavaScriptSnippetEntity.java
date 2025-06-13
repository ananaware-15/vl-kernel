package com.tracelink.dnp.sdk.context.js.rx;

import com.tracelink.dnp.polyglot.Language;
import com.tracelink.dnp.polyglot.js.JavaScriptFileAdapter;

import static java.util.Collections.singletonList;

public class JavaScriptSnippetEntity extends SnippetEntity {

    /**
     * Construct JavaScriptSnippetEntity.
     *
     * @param contents     - Snippet contents
     * @param functionName - Name of function exported by the snippet
     */
    public JavaScriptSnippetEntity(String contents, String functionName) {
        this(contents, functionName, false);
    }

    /**
     * Construct JavaScriptSnippetEntity.
     *
     * @param contents     - Snippet contents
     * @param functionName - Name of function exported by the snippet
     * @param cached       - Whether the snippet should be cached
     */
    public JavaScriptSnippetEntity(String contents, String functionName, boolean cached) {
        super(Language.JavaScript,
                new JavaScriptFileAdapter().adaptFile(contents, singletonList(functionName)).getContent(),
                functionName,
                cached);
    }
}
