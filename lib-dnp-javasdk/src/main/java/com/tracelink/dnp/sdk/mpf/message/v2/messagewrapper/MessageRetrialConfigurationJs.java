/*
 *  Copyright (C) 2023. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.message.v2.messagewrapper;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.api.messages.v2.payload.MessageRetrialConfiguration;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsProperty;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import org.graalvm.polyglot.HostAccess;

/**
 * Message Retrial Configuration information for Javascript handlers.
 * Created by jvaldez on 14NOV2023
 */
@JsClass(displayName = "MessageRetrialConfiguration")
public class MessageRetrialConfigurationJs {

    private int maxRetryCount;
    private long parkBackOffInSeconds;

    public MessageRetrialConfigurationJs() {
    }

    public MessageRetrialConfigurationJs(MessageRetrialConfiguration retryConfig) {
        this.maxRetryCount = retryConfig.getMaxRetryCount();
        this.parkBackOffInSeconds = retryConfig.getParkBackOffInSeconds();
    }

    @HostAccess.Export
    @JsProperty(type = int.class, name = "maxRetryCount",
            description = "Gets the maxRetryCount of MessageRetrialConfiguration")
    @JsonProperty("maxRetryCount")
    public int getMaxRetryCount() {
        return maxRetryCount;
    }

    @HostAccess.Export
    @JsProperty(type = Long.class, name = "parkBackOffInSeconds",
            description = "Gets the parkBackOffInSeconds of MessageRetrialConfiguration")
    @JsonProperty("parkBackOffInSeconds")
    public long getParkBackOffInSeconds() {
        return parkBackOffInSeconds;
    }

    @HostAccess.Export
    @JsonProperty("maxRetryCount")
    public void setMaxRetryCount(int maxRetryCount) {
        this.maxRetryCount = maxRetryCount;
    }

    @HostAccess.Export
    @JsonProperty("parkBackOffInSeconds")
    public void setParkBackOffInSeconds(long parkBackOffInSeconds) {
        this.parkBackOffInSeconds = parkBackOffInSeconds;
    }

    @JsFunction(description = "Set the maxRetryCount value and return this object.",
            parameters = {
                    @JsParameter(type = int.class,
                            name = "maxRetryCount",
                            description = "maxRetryCount")},
            returnType = @JsReturnType(type = MessageRetrialConfigurationJs.class,
                    description = "MessageRetrialConfiguration"))
    @HostAccess.Export
    public MessageRetrialConfigurationJs withMaxRetryCount(int maxRetryCount) {
        this.maxRetryCount = maxRetryCount;
        return this;
    }

    @JsFunction(description = "Set the parkBackOffInSeconds value and return this object.",
            parameters = {
                    @JsParameter(type = Long.class,
                            name = "parkBackOffInSeconds",
                            description = "parkBackOffInSeconds")},
            returnType = @JsReturnType(type = MessageRetrialConfigurationJs.class,
                    description = "MessageRetrialConfiguration"))
    @HostAccess.Export
    public MessageRetrialConfigurationJs withParkBackOffInSeconds(long parkBackOffInSeconds) {
        this.parkBackOffInSeconds = parkBackOffInSeconds;
        return this;
    }
}
