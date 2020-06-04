/*
 * Copyright (C) 2020. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import com.tracelink.dnp.api.TLObject;

/**
 * Created on 6/3/20
 *
 * @author Alex Stucki
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({"testField"})
public class PayloadTestObject implements TLObject {

    @JsonProperty("testField")
    private String testField;

    public PayloadTestObject() {}

    public PayloadTestObject(String testField) {
        this.testField = testField;
    }

    /**
     * Get the testField.
     *
     * @return the testField
     */
    @JsonProperty("testField")
    public String getTestField() {
        return testField;
    }

    /**
     * Sets testField.
     *
     * @param testField the testField
     */
    @JsonProperty("testField")
    public void setTestField(String testField) {
        this.testField = testField;
    }
}
