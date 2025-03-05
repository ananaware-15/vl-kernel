package com.tracelink.dnp.sdk.context.worldview.common;

import com.google.common.base.Strings;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.json.Json;

import java.nio.charset.StandardCharsets;
import java.util.Base64;

public class PagingInfoDetails {

    private int pageIndex;
    private String pagingInfoKey;

    public PagingInfoDetails() {
        this.pageIndex = 0;
    }

    public PagingInfoDetails(int pageIndex) {
        this.pageIndex = pageIndex;
    }

    public PagingInfoDetails(int pageIndex, String pagingInfoKey) {
        this.pageIndex = pageIndex;
        this.pagingInfoKey = pagingInfoKey;
    }

    public int getPageIndex() {
        return pageIndex;
    }

    public void setPageIndex(int pageIndex) {
        this.pageIndex = pageIndex;
    }

    public String getPagingInfoKey() {
        return pagingInfoKey;
    }

    public void setPagingInfoKey(String pagingInfoKey) {
        this.pagingInfoKey = pagingInfoKey;
    }


    /**
     * Returns base64 encoded String for the object of pagingInfoDetails
     *
     * @param pagingInfoDetails pagingInfoDetails object containing pageIndex and pageInfoKey
     * @return encoded String for pagingInfoDetails
     */
    public static String getAsString(PagingInfoDetails pagingInfoDetails) {
        if (pagingInfoDetails == null) {
            return null;
        } else {
            byte[] pagingInfoDetailsBytes = Json.encode(pagingInfoDetails).getBytes();
            return Base64.getEncoder().encodeToString(pagingInfoDetailsBytes);
        }
    }

    /**
     * Returns object of PagingInfoDetails from encoded String
     *
     * @param pagingInfoDetailsString encoded String for PagingInfoDetails received as paginginfo in query req
     * @return PagingInfoDetails String for pagingInfoDetails
     */
    public static Try<PagingInfoDetails> getFromString(String pagingInfoDetailsString) {
        return Strings.isNullOrEmpty(pagingInfoDetailsString)
                ? Try.failure(new IllegalArgumentException("pagingInfoDetailsString is null or empty"))
                : Try.of(() -> {
                    byte[] pagingInfoDetailsBytes = Base64.getDecoder().decode(pagingInfoDetailsString);
                    String str = new String(pagingInfoDetailsBytes, StandardCharsets.UTF_8);
                    return (PagingInfoDetails)Json.decodeValue(str, PagingInfoDetails.class);
                });
    }
}
