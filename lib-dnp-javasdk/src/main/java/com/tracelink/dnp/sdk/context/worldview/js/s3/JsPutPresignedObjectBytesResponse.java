package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsProperty;

import java.net.http.HttpResponse;

import static org.apache.commons.lang3.StringUtils.defaultString;

@JsClass(displayName = "S3PutPresignedObjectBytesResponse", description = "S3 Put Presigned Object Bytes Response")
public class JsPutPresignedObjectBytesResponse {
    private Integer statusCode;
    private String httpBody;


    /**
     * Build a new JsPutPresignedObjectBytesResponse from an AWS response.
     *
     * @param httpResponse Http response object
     * @return new JsPutPresignedObjectBytesResponse
     */
    public static JsPutPresignedObjectBytesResponse fromAwsResponse(HttpResponse<String> httpResponse) {
        return new JsPutPresignedObjectBytesResponse()
                .withStatusCode(httpResponse.statusCode())
                .withHttpBody(defaultString(httpResponse.body()));
    }

    @JsProperty(type = Integer.class,
            name = "statusCode",
            description = "Http status code when calling put using presigned URL.")
    @JsonProperty("statusCode")
    public Integer getStatusCode() {
        return statusCode;
    }

    public void setStatusCode(Integer statusCode) {
        this.statusCode = statusCode;
    }

    public JsPutPresignedObjectBytesResponse withStatusCode(Integer statusCode) {
        this.statusCode = statusCode;
        return this;
    }

    @JsProperty(type = String.class,
            name = "httpBody",
            description = "Http response body when calling put using presigned URL.")
    @JsonProperty("httpBody")
    public String getHttpBody() {
        return httpBody;
    }

    public void setHttpBody(String httpBody) {
        this.httpBody = httpBody;
    }

    public JsPutPresignedObjectBytesResponse withHttpBody(String httpBody) {
        this.httpBody = httpBody;
        return this;
    }

}
