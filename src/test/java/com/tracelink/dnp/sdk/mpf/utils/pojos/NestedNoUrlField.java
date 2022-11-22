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

    @JsonProperty("name")
    public String getName() {
        return name;
    }

    @JsonProperty("name")
    public void setName(String name) {
        this.name = name;
    }
    public NestedNoUrlField withName(String name) {
        this.name = name;
        return this;
    }

    @JsonProperty("address")
    public String getAddress() {
        return address;
    }

    @JsonProperty("address")
    public void setAddress(String address) {
        this.address = address;
    }
    public NestedNoUrlField withAddress(String address) {
        this.address = address;
        return this;
    }

    @Override
    public boolean equals(Object obj) {
        if (obj instanceof NestedNoUrlField) {
            NestedNoUrlField other = (NestedNoUrlField) obj;
            return other.getAddress().equals(this.getAddress())
                    && other.getName().equals(this.getName());
        } else {
            return super.equals(obj);
        }
    }
}