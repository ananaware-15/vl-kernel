package com.tracelink.dnp.pojos.kernel;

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
        "name",
        "applicationId",
        "applicationStartupPriority",
        "manifests"})
public class ApplicationConfig {
    @JsonProperty("name")
    private String name;
    @JsonProperty("applicationId")
    private String applicationId;
    @JsonProperty("applicationStartupPriority")
    private String applicationStartupPriority;
    @JsonProperty("manifests")
    private List<ManifestConfig> manifests = new ArrayList<>();

    @JsonProperty("name")
    public String getName() {
        return name;
    }

    @JsonProperty("name")
    public void setName(String name) {
        this.name = name;
    }

    public ApplicationConfig withName(String name) {
        this.name = name;
        return this;
    }

    @JsonProperty("applicationId")
    public String getApplicationId() {
        return applicationId;
    }

    @JsonProperty("applicationId")
    public void setApplicationId(String applicationId) {
        this.applicationId = applicationId;
    }

    public ApplicationConfig withApplicationId(String applicationId) {
        this.applicationId = applicationId;
        return this;
    }

    @JsonProperty("applicationStartupPriority")
    public String getApplicationStartupPriority() {
        return applicationStartupPriority;
    }

    @JsonProperty("applicationStartupPriority")
    public void setApplicationStartupPriority(String applicationStartupPriority) {
        this.applicationStartupPriority = applicationStartupPriority;
    }

    public ApplicationConfig withApplicationStartupPriority(String applicationStartupPriority) {
        this.applicationStartupPriority = applicationStartupPriority;
        return this;
    }

    @JsonProperty("manifests")
    public List<ManifestConfig> getManifests() {
        return manifests;
    }

    @JsonProperty("manifests")
    public void setManifests(List<ManifestConfig> manifests) {
        this.manifests = manifests;
    }

    public ApplicationConfig withManifests(List<ManifestConfig> manifests) {
        this.manifests = manifests;
        return this;
    }

    @Override
    public String toString() {
        return new ToStringBuilder(this)
                .append("name", name)
                .append("applicationId", applicationId)
                .append("manifests", manifests)
                .toString();
    }

    @Override
    public int hashCode() {
        return new HashCodeBuilder()
                .append(name)
                .append(manifests)
                .append(applicationId)
                .toHashCode();
    }

    @Override
    public boolean equals(Object other) {
        if (other == this) {
            return true;
        }
        if ((other instanceof ApplicationConfig) == false) {
            return false;
        }
        ApplicationConfig rhs = ((ApplicationConfig) other);
        return new EqualsBuilder()
                .append(name, rhs.name)
                .append(manifests, rhs.manifests)
                .append(applicationId, rhs.applicationId)
                .isEquals();
    }

}
