package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadResponse;

public class JsAbortMultipartUploadResponse {
    private String requestCharged;

    /**
     * Build a new JsAbortMultipartUploadResponse from an AWS AbortMultipartUploadResponse object.
     *
     * @param sbortMultipartUploadResponse - AWS AbortMultipartUploadResponse object
     * @return new JsAbortMultipartUploadResponse
     */
    public static JsAbortMultipartUploadResponse fromAwsResponse(
            AbortMultipartUploadResponse sbortMultipartUploadResponse) {
        return new JsAbortMultipartUploadResponse()
                .withRequestCharged(sbortMultipartUploadResponse.requestChargedAsString());
    }

    @JsProperty(type = String.class,
            name = "requestCharged",
            description = "The requestCharged.")
    @JsonProperty("requestCharged")
    public String getRequestCharged() {
        return requestCharged;
    }

    public JsAbortMultipartUploadResponse withRequestCharged(String requestCharged) {
        this.requestCharged = requestCharged;
        return this;
    }
}
