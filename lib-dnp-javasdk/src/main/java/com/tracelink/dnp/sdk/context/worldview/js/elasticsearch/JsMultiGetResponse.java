package com.tracelink.dnp.sdk.context.worldview.js.elasticsearch;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import org.elasticsearch.action.get.MultiGetItemResponse;
import org.elasticsearch.action.get.MultiGetResponse;

import java.util.Arrays;

@JsClass(displayName = "ElasticsearchMultiGetResponse",
        description = "Response from Elasticsearch multi get action")
public class JsMultiGetResponse {

    private JsMultiGetItemResponse[] jsMultiGetItemResponses;

    /**
     * Build a new JsMultiGetResponse from an Elasticsearch response.
     *
     * @param multiGetResponse - Elasticsearch response
     * @return new JsMultiGetResponse
     */
    public static JsMultiGetResponse fromElasticsearchResponse(MultiGetResponse multiGetResponse) {
        return new JsMultiGetResponse()
                .withResponses(multiGetResponse.getResponses());
    }

    @JsProperty(type = JsMultiGetItemResponse.class,
            name = "jsMultiGetItemResponses",
            isArray = true,
            description = "Multi-Get item responses")
    @JsonProperty("jsMultiGetItemResponses")
    public JsMultiGetItemResponse[] getResponses() {
        return jsMultiGetItemResponses;
    }

    @JsonProperty("jsMultiGetItemResponses")
    public void setResponses(JsMultiGetItemResponse[] jsMultiGetItemResponses) {
        this.jsMultiGetItemResponses = jsMultiGetItemResponses;
    }

    /**
     * Set multi get response items
     *
     * @param multiGetItemResponses multiGetItemResponses
     * @return JsMultiGetResponse
     */
    public JsMultiGetResponse withResponses(MultiGetItemResponse[] multiGetItemResponses) {
        this.jsMultiGetItemResponses = Arrays.stream(multiGetItemResponses)
                .map(JsMultiGetItemResponse::fromElasticsearchResponse)
                .toArray(JsMultiGetItemResponse[]::new);
        return this;
    }

}
