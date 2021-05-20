package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.elasticsearch.search.SearchHit;

public class JsPit {
    private String id;
    private int keepAliveInMinutes;

    @JsonProperty("keepAliveInMinutes")
    public int getKeepAliveInMinutes() {
        return keepAliveInMinutes;
    }

    public void setKeepAliveInMinutes(int keepAliveInMinutes) {
        this.keepAliveInMinutes = keepAliveInMinutes;
    }

    public JsPit withKeepAliveInMinutes(int keepAliveInMinutes) {
        this.keepAliveInMinutes = keepAliveInMinutes;
        return this;
    }

    @JsonProperty("id")
    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public JsPit withId(String id) {
        this.id = id;
        return this;
    }
}
