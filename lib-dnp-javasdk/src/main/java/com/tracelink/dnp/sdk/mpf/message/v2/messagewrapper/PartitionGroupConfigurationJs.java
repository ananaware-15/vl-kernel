/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import org.graalvm.polyglot.HostAccess;

/**
 * Partition Group Config for JS handlers
 * Created by astucki on 30NOV2023
 */
@JsClass(displayName = "PartitionGroupConfiguration")
public class PartitionGroupConfigurationJs {
    private String partitionGroupName;
    private String partitionKey;
    private boolean failOnInvalidPartitionGroup = false;

    public PartitionGroupConfigurationJs() {}

    /**
     * Construct JS object from partitionGroupConfiguration
     *
     * @param partitionGroupConfiguration Object to create from
     */
    public PartitionGroupConfigurationJs(PartitionGroupConfiguration partitionGroupConfiguration) {
        this.partitionGroupName = partitionGroupConfiguration.getPartitionGroupName();
        this.partitionKey = partitionGroupConfiguration.getPartitionKey();
        this.failOnInvalidPartitionGroup = partitionGroupConfiguration.getFailOnInvalidPartitionGroup();
    }

    @HostAccess.Export
    @JsProperty(type = String.class, name = "partitionGroupName", description = "Gets the partition group name")
    @JsonProperty("partitionGroupName")
    public String getPartitionGroupName() {
        return partitionGroupName;
    }

    @HostAccess.Export
    @JsonProperty("partitionGroupName")
    public void setPartitionGroupName(String partitionGroupName) {
        this.partitionGroupName = partitionGroupName;
    }

    @JsFunction(description = "Set partition group name and return this object.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "partitionGroupName",
                            description = "partition group name")},
            returnType = @JsReturnType(type = PartitionGroupConfigurationJs.class,
                    description = "PartitionGroupConfiguration"))
    @HostAccess.Export
    public PartitionGroupConfigurationJs withPartitionGroupName(String partitionGroupName) {
        this.partitionGroupName = partitionGroupName;
        return this;
    }

    @HostAccess.Export
    @JsProperty(type = String.class, name = "partitionKey", description = "Gets the partition key")
    @JsonProperty("partitionKey")
    public String getPartitionKey() {
        return partitionKey;
    }

    @HostAccess.Export
    @JsonProperty("partitionKey")
    public void setPartitionKey(String partitionKey) {
        this.partitionKey = partitionKey;
    }

    @JsFunction(description = "Set partition key and return this object.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "partitionKey",
                            description = "partition key")},
            returnType = @JsReturnType(type = PartitionGroupConfigurationJs.class,
                    description = "PartitionGroupConfiguration"))
    @HostAccess.Export
    public PartitionGroupConfigurationJs withPartitionKey(String partitionKey) {
        this.partitionKey = partitionKey;
        return this;
    }

    @HostAccess.Export
    @JsProperty(type = Boolean.class, name = "failOnInvalidPartitionGroup",
            description = "Gets the failOnInvalidPartitionGroup value")
    @JsonProperty("failOnInvalidPartitionGroup")
    public boolean isFailOnInvalidPartitionGroup() {
        return failOnInvalidPartitionGroup;
    }

    @HostAccess.Export
    @JsonProperty("failOnInvalidPartitionGroup")
    public void setFailOnInvalidPartitionGroup(boolean failOnInvalidPartitionGroup) {
        this.failOnInvalidPartitionGroup = failOnInvalidPartitionGroup;
    }

    @JsFunction(description = "Set the value for failOnInvalidPartitionGroup and return this object.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "failOnInvalidPartitionGroup",
                            description = "whether the message should fail if the provided group is invalid.")},
            returnType = @JsReturnType(type = PartitionGroupConfigurationJs.class,
                    description = "PartitionGroupConfiguration"))
    @HostAccess.Export
    public PartitionGroupConfigurationJs withFailOnInvalidPartitionGroup(boolean failOnInvalidPartitionGroup) {
        this.failOnInvalidPartitionGroup = failOnInvalidPartitionGroup;
        return this;
    }
}
