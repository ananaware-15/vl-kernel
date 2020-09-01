package com.tracelink.dnp.kernel.cofigs;

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonPropertyOrder;
import org.apache.commons.lang3.builder.EqualsBuilder;
import org.apache.commons.lang3.builder.HashCodeBuilder;
import org.apache.commons.lang3.builder.ToStringBuilder;

import java.util.ArrayList;
import java.util.List;

@JsonInclude(JsonInclude.Include.NON_NULL)
@JsonPropertyOrder({
        "applicationVersionIdentifier",
        "modules"})
public class VersionConfig {

    @JsonProperty("applicationVersionIdentifier")
    private String applicationVersionIdentifier;
    @JsonProperty("modules")
    private List<ModuleConfig> modules = new ArrayList<>();

    @JsonProperty("applicationVersionIdentifier")
    public String getApplicationVersionIdentifier() {
        return applicationVersionIdentifier;
    }

    @JsonProperty("applicationVersionIdentifier")
    public void setApplicationVersionIdentifier(String applicationVersionIdentifier) {
        this.applicationVersionIdentifier = applicationVersionIdentifier;
    }

    public VersionConfig withApplicationVersionIdentifier(String applicationVersionIdentifier) {
        this.applicationVersionIdentifier = applicationVersionIdentifier;
        return this;
    }

    @JsonProperty("modules")
    public List<ModuleConfig> getModules() {
        return modules;
    }

    @JsonProperty("modules")
    public void setModules(List<ModuleConfig> modules) {
        this.modules = modules;
    }

    public VersionConfig withModules(List<ModuleConfig> modules) {
        this.modules = modules;
        return this;
    }

    @Override
    public String toString() {
        return new ToStringBuilder(this)
                .append("applicationVersionIdentifier", applicationVersionIdentifier)
                .append("modules", modules).toString();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder().append(applicationVersionIdentifier).append(modules).toHashCode();
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof VersionConfig) == false) {
            return false;
        }
        VersionConfig rhs = ((VersionConfig) other);
        return new EqualsBuilder()
                .append(applicationVersionIdentifier, rhs.applicationVersionIdentifier)
                .append(modules, rhs.modules).isEquals();
    }

}
