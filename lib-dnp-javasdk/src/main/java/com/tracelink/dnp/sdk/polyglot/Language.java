package com.tracelink.dnp.sdk.polyglot;

public enum Language {
    None(""),
    JavaScript("js");

    private final String id;

    Language(String id) {
        this.id = id;
    }

    public String id() {
        return id;
    }

    public static boolean isExecutable(Language language) {
        return (language != null) && (language != None);
    }
}
