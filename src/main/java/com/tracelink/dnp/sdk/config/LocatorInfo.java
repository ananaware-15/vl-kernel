package com.tracelink.dnp.sdk.config;

import com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.commons.lang3.StringUtils;

import java.util.Optional;

public class LocatorInfo {

    @JsonProperty("deploymentName")
    public String deploymentName = "--";

    @JsonProperty("deploymentTag")
    public String deploymentTag = "--";

    @JsonProperty("namespace")
    public String namespace = "--";

    @JsonProperty("local")
    public Boolean local = Optional.ofNullable(System.getProperty("local", "false"))
            .filter(StringUtils::isNotEmpty)
            .map(Boolean::valueOf)
            .orElse(false);
}
