package com.tracelink.dnp.sdk.context.worldview;

public enum ElasticsearchActionType {

    READ("_read"),
    WRITE("_write");

    private final String indexAliasSuffix;

    private ElasticsearchActionType(String indexAliasSuffix) {
        this.indexAliasSuffix = indexAliasSuffix;
    }

    public String getIndexAliasSuffix() {
        return this.indexAliasSuffix;
    }

}
