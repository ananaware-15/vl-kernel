package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;
import software.amazon.awssdk.services.s3.model.CompletedPart;

@JsClass(displayName = "S3CompletedPart",
        description = " The S3 equivalent of CompletedPart")
public class JsCompletedPart {
    private String etag;
    private Integer partNumber;

    /**
     * Build a new JsCompletedPart from an AWS CompletedPart object.
     *
     * @param completedPart - AWS CompletedPart object
     * @return new JsCompletedPart
     */
    public static JsCompletedPart fromAws(CompletedPart completedPart) {
        return new JsCompletedPart()
                .withgetEtag(completedPart.eTag())
                .withPartNumber(completedPart.partNumber());
    }

    /**
     * Build a new AWS CompletedPart from a JsCompletedPart object.
     *
     * @param jsCompletedPart - The JsCompletedPart object.
     * @return a AWS CompletedPart.
     */
    public static CompletedPart toAws(JsCompletedPart jsCompletedPart) {
        return CompletedPart.builder()
                .eTag(jsCompletedPart.getEtag())
                .partNumber(jsCompletedPart.getPartNumber())
                .build();
    }

    @JsProperty(type = String.class,
            name = "eTag",
            description = "the complete part eTag")
    @JsonProperty("eTag")
    public String getEtag() {
        return etag;
    }

    public JsCompletedPart withgetEtag(String etag) {
        this.etag = etag;
        return this;
    }

    @JsProperty(type = Integer.class,
            name = "partNumber",
            description = "the complete part number")
    @JsonProperty("partNumber")
    public Integer getPartNumber() {
        return partNumber;
    }

    public JsCompletedPart withPartNumber(Integer partNumber) {
        this.partNumber = partNumber;
        return this;
    }
}