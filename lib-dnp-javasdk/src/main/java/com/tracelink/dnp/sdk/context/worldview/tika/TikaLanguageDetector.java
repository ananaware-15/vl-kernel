package com.tracelink.dnp.sdk.context.worldview.tika;

import org.apache.tika.language.detect.LanguageResult;

import java.io.IOException;

public class TikaLanguageDetector implements LanguageDetector {

    private static final TikaLanguageDetector INSTANCE;

    static {
        try {
            INSTANCE = new TikaLanguageDetector();
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    private final org.apache.tika.language.detect.LanguageDetector languageDetector;

    private TikaLanguageDetector() throws IOException {
        this.languageDetector = org.apache.tika.language.detect.LanguageDetector.getDefaultLanguageDetector();
        this.languageDetector.loadModels();
    }

    public static TikaLanguageDetector getInstance() {
        return INSTANCE;
    }

    @Override
    public String detectLanguage(String content) {
        LanguageResult result = languageDetector.detect(content);
        return result.isReasonablyCertain() ? result.getLanguage() : "Unknown";
    }
}


