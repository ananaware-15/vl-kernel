package com.tracelink.dnp.sdk.config;

import com.fasterxml.jackson.annotation.JsonProperty;

public class LocatorInfo {

    @JsonProperty("deploymentName")
    public String deploymentName = "--";

    @JsonProperty("deploymentTag")
    public String deploymentTag = "--";

    @JsonProperty("namespace")
    public String namespace = "--";

    @JsonProperty("local")
    public Boolean local = false;
}
