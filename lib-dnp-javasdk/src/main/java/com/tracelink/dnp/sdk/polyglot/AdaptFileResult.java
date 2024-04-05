package com.tracelink.dnp.sdk.polyglot;

import java.util.List;

public class AdaptFileResult {
    private final String content;
    private final List<String> exports;

    public AdaptFileResult(String content, List<String> exports) {
        this.content = content;
        this.exports = exports;
    }

    public String getContent() {
        return content;
    }

    public List<String> getExports() {
        return exports;
    }
}
