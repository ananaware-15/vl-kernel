package com.tracelink.dnp.sdk.context.js.rx;

import com.tracelink.dnp.sdk.polyglot.Language;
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
        super(Language.JavaScript,
                new JavaScriptFileAdapter().adaptFile(contents, singletonList(functionName)).getContent(),
                functionName);
    }
}
