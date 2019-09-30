package com.tracelink.dnp.sdk.eventHandlers.testClasses;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.List;

/**
 * @author bsingh
 * @Date 2019-03-01
 */
public class SQSEvent {
    @JsonProperty("Records")
    private List<SQSMessageRecord> records = null;

    @JsonProperty("Records")
    public List<SQSMessageRecord> getRecords() {
        return records;
    }

    @JsonProperty("Records")
    public void setRecords(List<SQSMessageRecord> records) {
        this.records = records;
    }
}
