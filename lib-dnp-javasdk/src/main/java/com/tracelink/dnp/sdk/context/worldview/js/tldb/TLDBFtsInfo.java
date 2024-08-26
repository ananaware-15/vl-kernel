package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;

@JsClass(displayName = "FtsInfo", description = "TLDB term full text search info")
@SuppressWarnings("unused")
public class TLDBFtsInfo {
    private String value;
    private int pageIndex;
    private TLDBSortField sortField;

    @JsProperty(type = String.class, name = "ftsInfo", description = "Full text search info")
    @JsonProperty("ftsInfo")
    public String getValue() {
        return this.value;
    }

    public void setValue(String value) {
        this.value = value;
    }

    @JsProperty(type = Integer.class, name = "pageIndex", description = "Page index")
    @JsonProperty("pageIndex")
    public int getPageIndex() {
        return this.pageIndex;
    }

    public void setPageIndex(int pageIndex) {
        this.pageIndex = pageIndex;
    }

    @JsProperty(type = TLDBSortField.class, name = "sortField", description = "Sort field")
    @JsonProperty("sortField")
    public TLDBSortField getSortField() {
        return sortField;
    }

    public void setSortField(TLDBSortField sortField) {
        this.sortField = sortField;
    }
}
