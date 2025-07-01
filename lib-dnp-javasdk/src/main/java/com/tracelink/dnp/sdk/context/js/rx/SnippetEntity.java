package com.tracelink.dnp.sdk.context.js.rx;

import com.tracelink.dnp.polyglot.ApplicationEntity;
import com.tracelink.dnp.polyglot.CachedFileSystem;
import com.tracelink.dnp.polyglot.Language;
import com.tracelink.dnp.polyglot.PolyglotConstants;
import com.tracelink.dnp.polyglot.PolyglotSource;

import java.nio.file.Path;

import static java.util.Collections.singletonList;

abstract class SnippetEntity extends ApplicationEntity<String> {

    private static final Path PATH = Path.of(".").toAbsolutePath();
    private final String contents;
    private final String functionName;
    private final boolean cached;
    private PolyglotSource polyglotSource;

    SnippetEntity(Language language, String contents, String functionName, boolean cached) {
        super(language, PolyglotConstants.POLYGLOT_CODE_SOURCE_NAME, PATH, singletonList(functionName), String.class);
        this.contents = contents;
        this.functionName = functionName;
        this.cached = cached;
    }

    public String getFunctionName() {
        return functionName;
    }

    @Override
    public PolyglotSource buildSource(CachedFileSystem fileSystem) {
        if ((polyglotSource == null) || !cached) {
            polyglotSource = PolyglotSource.builder()
                    .withLanguage(getLanguage())
                    .withCharacters(contents)
                    .withName(getName())
                    .withCached(cached)
                    .withInternal(false)
                    .withExports(singletonList(functionName))
                    .build();
        }
        return polyglotSource;
    }

    @Override
    public String decodeResponse(String response) {
        return response;
    }
}
