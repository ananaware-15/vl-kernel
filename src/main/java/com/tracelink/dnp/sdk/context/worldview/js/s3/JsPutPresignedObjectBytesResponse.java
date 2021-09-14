package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.net.http.HttpResponse;

import static org.apache.commons.lang3.StringUtils.defaultString;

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
