package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsEnum;
import com.tracelink.dnp.polyglot.docs.annotations.JsEnumValue;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import com.tracelink.dnp.sdk.models.GenericTLObject;

import java.util.LinkedHashMap;

@JsClass(displayName = "SortField", description = "TLDB FTS sort field info")
@SuppressWarnings("unused")
public class TLDBSortField {

    @JsEnum(displayName = "SortFieldOrder",
            values = {
                    @JsEnumValue(name = "ASCENDING", value = "ASCENDING"),
                    @JsEnumValue(name = "DESCENDING", value = "DESCENDING")
            })
    public enum SortFieldOrder {
        ASCENDING,
        DESCENDING
    }

    private LinkedHashMap<String, SortFieldOrder> sortFieldMap = new LinkedHashMap<>();

    @JsonProperty("sortFieldMap")
    @JsProperty(type = GenericTLObject.class,
            name = "sortFieldMap",
            description = "Collection of field name / sort order pairs")
    public LinkedHashMap<String, SortFieldOrder> getSortFieldMap() {
        return sortFieldMap;
    }

    public void setSortFieldMap(LinkedHashMap<String, SortFieldOrder> sortFieldMap) {
        this.sortFieldMap = sortFieldMap;
    }
}
