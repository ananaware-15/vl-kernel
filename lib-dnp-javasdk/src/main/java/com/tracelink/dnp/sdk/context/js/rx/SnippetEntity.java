package com.tracelink.dnp.sdk.context.js.rx;

import com.tracelink.dnp.sdk.polyglot.ApplicationEntity;
import com.tracelink.dnp.sdk.polyglot.CachedFileSystem;
import com.tracelink.dnp.sdk.polyglot.Language;
import com.tracelink.dnp.sdk.polyglot.PolyglotSource;
import com.tracelink.dnp.sdk.utils.GlobalConstants;

import java.nio.file.Path;
import java.util.function.Supplier;

import static java.util.Collections.singletonList;

abstract class SnippetEntity extends ApplicationEntity<String> {

    private static final Path PATH = Path.of(".").toAbsolutePath();
    private final PolyglotSource source;
    private final String functionName;

    SnippetEntity(Language language, String functionName, Supplier<PolyglotSource> sourceFactory) {
        super(language, GlobalConstants.POLYGLOT_CODE_SOURCE_NAME, PATH, singletonList(functionName), String.class);
        this.source = sourceFactory.get();
        this.functionName = functionName;
    }

    public String getFunctionName() {
        return functionName;
    }

    @Override
    public PolyglotSource buildSource(CachedFileSystem fileSystem) {
        return source;
    }

    @Override
    public String decodeResponse(String response) {
        return response;
    }
}
