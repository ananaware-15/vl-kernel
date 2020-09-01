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
        "manifestIdentifier",
        "modules"})
public class ManifestConfig {

    @JsonProperty("manifestIdentifier")
    private String manifestIdentifier;
    @JsonProperty("modules")
    private List<ModuleConfig> modules = new ArrayList<>();

    @JsonProperty("manifestIdentifier")
    public String getManifestIdentifier() {
        return manifestIdentifier;
    }

    @JsonProperty("manifestIdentifier")
    public void setManifestIdentifier(String manifestIdentifier) {
        this.manifestIdentifier = manifestIdentifier;
    }

    public ManifestConfig withManifestIdentifier(String manifestIdentifier) {
        this.manifestIdentifier = manifestIdentifier;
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

    public ManifestConfig withModules(List<ModuleConfig> modules) {
        this.modules = modules;
        return this;
    }

    @Override
    public String toString() {
        return new ToStringBuilder(this)
                .append("manifestIdentifier", manifestIdentifier)
                .append("modules", modules).toString();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder().append(modules).append(manifestIdentifier).toHashCode();
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof ManifestConfig) == false) {
            return false;
        }
        ManifestConfig rhs = ((ManifestConfig) other);
        return new EqualsBuilder()
                .append(modules, rhs.modules)
                .append(manifestIdentifier, rhs.manifestIdentifier)
                .isEquals();
    }

}
