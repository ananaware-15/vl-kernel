package com.tracelink.dnp.sdk.polyglot;

public enum Language {
    JavaScript("js"),
    JavaScriptLegacy("js");

    private final String id;

    Language(String id) {
        this.id = id;
    }

    public String id() {
        return id;
    }
}
