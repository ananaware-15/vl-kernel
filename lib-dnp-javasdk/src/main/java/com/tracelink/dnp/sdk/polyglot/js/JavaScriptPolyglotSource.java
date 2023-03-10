package com.tracelink.dnp.sdk.polyglot.js;

import com.tracelink.dnp.sdk.polyglot.AbstractPolyglotSource;
import com.tracelink.dnp.sdk.polyglot.Language;
import com.tracelink.dnp.sdk.polyglot.PolyglotSource;
import com.tracelink.dnp.sdk.polyglot.PolyglotSourceBuilder;

public class JavaScriptPolyglotSource extends AbstractPolyglotSource implements PolyglotSource {

    private static final String MIME_TYPE = "application/javascript";

    public JavaScriptPolyglotSource(PolyglotSourceBuilder builder) {
        super(Language.JavaScript, MIME_TYPE, builder);
    }
}
