package com.tracelink.dnp.sdk.mpf.utils.pojos;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({"name", "address"})
public class NestedNoUrlField {
    @JsonProperty("name")
    private String name;
    @JsonProperty("address")
    private String address;
    public String getName() {
        return name;
    }
    public void setName(String name) {
        this.name = name;
    }
    public NestedNoUrlField withName(String name) {
        this.name = name;
        return this;
    }
    public String getAddress() {
        return address;
    }
    public void setAddress(String address) {
        this.address = address;
    }
    public NestedNoUrlField withAddress(String address) {
        this.address = address;
        return this;
    }
}