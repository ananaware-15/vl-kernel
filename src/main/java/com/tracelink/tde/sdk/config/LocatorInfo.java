package com.tracelink.tde.sdk.config;

import com.fasterxml.jackson.annotation.JsonProperty;

public class LocatorInfo {

    @JsonProperty("provider")
    public String provider = "--";

    @JsonProperty("build-number")
    public String buildNumber = "--";

    @JsonProperty("pkg-name")
    public String packageName = "--";

    @JsonProperty("pkg-version")
    public String packageVersion = "--";

    @JsonProperty("namespace")
    public String namespace = "--";

    @JsonProperty("local")
    public Boolean local = false;
}
