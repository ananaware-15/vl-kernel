package com.tracelink.dnp.sdk.context.worldview.tika;

/**
 * Clean content by removing excess whitespace, special characters, etc.
 */
public class ContentCleaner {

    /**
     *
     * @param content content
     * @return string
     */
    public static String cleanContent(String content) {
        return content.replaceAll("\\s{2,}", " ").trim().toLowerCase();
    }
}
