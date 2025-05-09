package com.tracelink.dnp.sdk.context.worldview.tika;

import org.apache.tika.metadata.Metadata;

public class TikaProcessingResult {
    private final String content;
    private final Metadata metadata;
    private final String language;

    /**
     * @param content  content
     * @param metadata metadata
     * @param language language
     */
    public TikaProcessingResult(String content, Metadata metadata, String language) {
        this.content = content != null ? content : "";
        this.metadata = metadata != null ? metadata : new Metadata();
        this.language = language != null ? language : "";
    }

    /**
     * Create an empty TikaProcessingResult
     *
     * @return TikaProcessingResult
     */
    public static TikaProcessingResult empty() {
        return new TikaProcessingResult("", new Metadata(), "");
    }

    public String getContent() {
        return content;
    }

    public Metadata getMetadata() {
        return metadata;
    }

    public String getLanguage() {
        return language;
    }
}
