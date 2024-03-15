package com.tracelink.dnp.sdk.polyglot;

import java.util.Collections;
import java.util.List;

public class UncachedFileAdapter implements FileAdapter {

    @Override
    public Language getLanguage() {
        return Language.None;
    }

    @Override
    public List<String> supportedFileExtensions() {
        return Collections.singletonList("json");
    }

    @Override
    public AdaptFileResult adaptFile(String fileContents, List<String> defaultExports) {
        return new AdaptFileResult(fileContents, defaultExports);
    }
}
