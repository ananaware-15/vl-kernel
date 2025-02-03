package com.tracelink.dnp.sdk.context.worldview.tika;

import org.apache.tika.metadata.Metadata;

public class FileProcessingResult {
    private final String content;
    private final Metadata metadata;
    private String language;

    public void setLanguage(String language) {
        this.language = language;
    }

    /**
     *
     * @param content content
     * @param metadata metadata
     * @param language language
     */
    public FileProcessingResult(String content, Metadata metadata, String language) {
        this.content = content;
        this.metadata = metadata;
        this.language = language;
    }

    /**
     *
     * @param content content
     * @param metadata metadata
     */
    public FileProcessingResult(String content, Metadata metadata) {
        this.content = content;
        this.metadata = metadata;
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



