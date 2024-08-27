package com.tracelink.dnp.sdk.context.worldview.js.tldb;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.api.context.worldview.tldb.query.ComparisonOperator;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsEnum;
import com.tracelink.dnp.polyglot.docs.annotations.JsEnumValue;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import com.tracelink.dnp.sdk.models.GenericTLObject;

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
            name = "ftsInfo",
            description = "TLDB term full text search info")
    public TLDBFtsInfo getFtsInfo() {
        return this.ftsInfo;
    }

    public void setFtsInfo(TLDBFtsInfo value) {
        this.ftsInfo = value;
    }

}
