package com.tracelink.dnp.sdk.models.s3;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.Lists;
import org.apache.commons.lang3.StringUtils;

import java.util.List;

public class S3Category2BucketMapping {

    @JsonProperty
    private String s3Type = "";

    @JsonProperty
    private List<String> bucketList = Lists.newArrayList();

    public S3Category2BucketMapping() {
    }

    public S3Category2BucketMapping(String s3Type, List<String> bucketList) {
        this.s3Type = s3Type;
        this.bucketList = bucketList;
    }

    @Override
    public String toString() {
        return "s3Category: " + s3Type + ", bucketList: " + StringUtils.join(bucketList, ", ");
    }

    public String getS3Type() {
        return s3Type;
    }

    public void setS3Type(String s3Type) {
        this.s3Type = s3Type;
    }

    public List<String> getBucketList() {
        return bucketList;
    }

    public void setBucketList(List<String> bucketList) {
        this.bucketList = bucketList;
    }
}