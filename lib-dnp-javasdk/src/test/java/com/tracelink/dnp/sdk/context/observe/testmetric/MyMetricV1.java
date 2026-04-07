package com.tracelink.dnp.sdk.context.observe.testmetric;

import com.fasterxml.jackson.annotation.JsonAnyGetter;
import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.tracelink.dnp.api.TLObject;

import java.util.HashMap;
import java.util.Map;

@SuppressWarnings("unused")
public class MyMetricV1 implements TLObject {
    private String id;
    private String schemaId;
    private Integer schemaVersion;
    private Data data;
    private Integer dataVersion;

    public String getId() {
        return id;
    }

    public void setId(String id) {
        this.id = id;
    }

    public MyMetricV1 withId(String id) {
        this.id = id;
        return this;
    }

    public String getSchemaId() {
        return schemaId;
    }

    public void setSchemaId(String schemaId) {
        this.schemaId = schemaId;
    }

    public MyMetricV1 withSchemaId(String schemaId) {
        this.schemaId = schemaId;
        return this;
    }

    public Integer getSchemaVersion() {
        return schemaVersion;
    }

    public void setSchemaVersion(Integer schemaVersion) {
        this.schemaVersion = schemaVersion;
    }

    public MyMetricV1 withSchemaVersion(Integer schemaVersion) {
        this.schemaVersion = schemaVersion;
        return this;
    }

    public Data getData() {
        return data;
    }

    public void setData(Data data) {
        this.data = data;
    }

    public MyMetricV1 withData(Data data) {
        this.data = data;
        return this;
    }

    public Integer getDataVersion() {
        return dataVersion;
    }

    public void setDataVersion(Integer dataVersion) {
        this.dataVersion = dataVersion;
    }

    public MyMetricV1 withDataVersion(Integer dataVersion) {
        this.dataVersion = dataVersion;
        return this;
    }

    @JsonIgnore
    private final Map<String, Object> additionalProperties = new HashMap<String, Object>();

    @JsonAnyGetter
    public Map<String, Object> getAdditionalProperties() {
        return this.additionalProperties;
    }

    @JsonAnySetter
    public void setAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
    }

    public MyMetricV1 withAdditionalProperty(String name, Object value) {
        this.additionalProperties.put(name, value);
        return this;
    }

    @Override
    public String toString() {
        return "MyMetricV1{id='%s', schemaId='%s', schemaVersion=%d, dataVersion=%d, data=%s}"
                .formatted(id, schemaId, schemaVersion, dataVersion, data);
    }
}
