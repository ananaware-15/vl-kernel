package com.tracelink.dnp.sdk.models.elasticsearch;

import com.fasterxml.jackson.annotation.JsonProperty;

/**
 * Class to encapsulate the per environment configuration for elastic search
 */
public class ElasticsearchConfiguration {

    public ElasticsearchConfiguration(String vpcEndpoint) {
        this.vpcEndpoint = vpcEndpoint;
    }

    public String getVpcEndpoint() {
        return vpcEndpoint;
    }

    public void setVpcEndpoint(String vpcEndpoint) {
        this.vpcEndpoint = vpcEndpoint;
    }

    @JsonProperty
    private String vpcEndpoint = "";


}
