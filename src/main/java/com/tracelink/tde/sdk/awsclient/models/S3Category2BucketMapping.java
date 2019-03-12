package com.tracelink.tde.sdk.awsclient.models;

import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.collect.Lists;
import org.apache.commons.lang3.StringUtils;

import java.util.List;

public class S3Category2BucketMapping {

    @JsonProperty
    private String s3Category = "";

    @JsonProperty
    private List<String> bucketList = Lists.newArrayList();

    public S3Category2BucketMapping() {
    }

    public S3Category2BucketMapping(String s3Category, List<String> bucketList) {
        this.s3Category = s3Category;
        this.bucketList = bucketList;
    }

    @Override
    public String toString() {
        return "s3Category: " + s3Category + ", bucketList: " + StringUtils.join(bucketList, ", ");
    }

    public String getS3Category() {
        return s3Category;
    }

    public void setS3Category(String s3Category) {
        this.s3Category = s3Category;
    }

    public List<String> getBucketList() {
        return bucketList;
    }

    public void setBucketList(List<String> bucketList) {
        this.bucketList = bucketList;
    }
}