package com.tracelink.dnp.sdk.context.worldview.tika;

/**
 * Utility class to clean up text content.
 */
public class ContentCleaner {

    /**
     * Cleans the given content by removing extra spaces and converting to lowercase.
     *
     * @param content the input text
     * @return cleaned text
     */
    public static String cleanContent(String content) {
        return content.replaceAll("\\s{2,}", " ").trim().toLowerCase();
    }
}
