package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.api.context.worldview.tldb.query.ComparisonOperator;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsEnum;
import com.tracelink.dnp.sdk.annotations.js.JsEnumValue;
import com.tracelink.dnp.sdk.annotations.js.JsProperty;
import com.tracelink.dnp.sdk.handlers.events.js.GenericTLObject;

import java.util.LinkedHashMap;

/**
 * The TLDB Term.
 */
@JsClass(displayName = "Term", description = "TLDB query term")
@SuppressWarnings("unused")
public class TLDBTerm {
    private static final String TYPE = "TERM";
    private ComparisonOperator comparisonOperator;
    private String schemaId;
    private String attributeName;
    private Object[] constants;
    private TLDBFtsInfo ftsInfo;

    @JsonProperty("type")
    @JsProperty(type = String.class,
            name = "type",
            description = "Must be \"TERM\"")
    public String getType() {
        return TYPE;
    }

    @JsonProperty("comparisonOperator")
    public String getComparisonOperator() {
        return this.comparisonOperator.name();
    }

    public void setComparisonOperator(String value) {
        this.comparisonOperator = ComparisonOperator.valueOf(value);
    }

    @JsonProperty("schemaId")
    public String getSchemaId() {
        return this.schemaId;
    }

    public void setSchemaId(String value) {
        this.schemaId = value;
    }

    @JsonProperty("attributeName")
    public String getAttributeName() {
        return this.attributeName;
    }

    public void setAttributeName(String value) {
        this.attributeName = value;
    }

    @JsonProperty("constants")
    @JsProperty(type = GenericTLObject.class,
            isArray = true,
            name = "constants",
            description = "Search values for schemaId/attribute name")
    public Object[] getConstants() {
        return this.constants;
    }

    public void setConstants(Object[] values) {
        this.constants = values;
    }

    @JsonProperty("ftsInfo")
    @JsProperty(type = TLDBFtsInfo.class,
            name = "FtsInfo",
            description = "TLDB term full text search info")
    public TLDBFtsInfo getFtsInfo() {
        return this.ftsInfo;
    }

    public void setFtsInfo(TLDBFtsInfo value) {
        this.ftsInfo = value;
    }

    @JsClass(displayName = "FtsInfo", description = "TLDB term full text search info")
    @SuppressWarnings("unused")
    public static class TLDBFtsInfo {
        private String value;
        private int pageIndex;
        private TLDBSortField sortField;

        @JsonProperty("ftsInfo")
        public String getValue() {
            return this.value;
        }

        public void setValue(String value) {
            this.value = value;
        }

        @JsonProperty("pageIndex")
        public int getPageIndex() {
            return this.pageIndex;
        }

        public void setPageIndex(int pageIndex) {
            this.pageIndex = pageIndex;
        }

        @JsonProperty("sortField")
        @JsProperty(type = TLDBSortField.class,
                name = "sortField")
        public TLDBSortField getSortField() {
            return sortField;
        }

        public void setSortField(TLDBSortField sortField) {
            this.sortField = sortField;
        }
    }

    @JsClass(displayName = "SortField", description = "TLDB FTS sort field info")
    @SuppressWarnings("unused")
    public static class TLDBSortField {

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
}
