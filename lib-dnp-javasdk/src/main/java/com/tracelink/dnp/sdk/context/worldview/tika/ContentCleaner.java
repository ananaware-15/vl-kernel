package com.tracelink.dnp.sdk.context.worldview.tika;

public class ContentCleaner {

    // Clean content by removing excess whitespace, special characters, etc.

    /**
     *
     * @param content content
     * @return string
     */
    public static String cleanContent(String content) {
        content = content.replaceAll("\\s{2,}", " ").trim(); // Removing excessive spaces
//        content = content.replaceAll("[^a-zA-Z0-9\\s]", " ");  // Removing special characters
        content = content.toLowerCase(); // Normalize text to lowercase
        return content;
    }
}

