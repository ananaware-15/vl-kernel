package com.tracelink.dnp.sdk.models.s3;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Optional;

public class S3BucketConfiguration {

    @JsonProperty
    private String bucket = "";

    @JsonProperty
    private String bucketType = "";

    @JsonProperty
    private Boolean clientSideEncryption = false;

    @JsonProperty
    private Boolean serverSideEncryption = false;

    @JsonProperty
    private Boolean defaultBucket = false;

    @JsonProperty
    private Boolean archiveBucket = false;

    public S3BucketConfiguration() {
    }

    /**
     * S3 Bucket configuration object.
     *
     * @param bucket - Bucket name
     * @param bucketType - Bucket category
     * @param clientSideEncryption - hasClientSideEncryption
     * @param serverSideEncryption - hasServerSideEncryption
     * @param defaultBucket - Is default bucket
     * @param archiveBucket - Is archive bucket
     */
    public S3BucketConfiguration(String bucket, String bucketType, Boolean clientSideEncryption,
                                 Boolean serverSideEncryption, Boolean defaultBucket, Boolean archiveBucket) {
        this.bucket = bucket;
        this.bucketType = bucketType;
        this.clientSideEncryption = clientSideEncryption;
        this.serverSideEncryption = serverSideEncryption;
        this.defaultBucket = defaultBucket;
        this.archiveBucket = archiveBucket;
    }

    @Override
    public String toString() {
        return "bucketName: " + bucketType + ", bucket: " + bucket + ", clientSideEncryption: "
                + Optional.of(clientSideEncryption).orElse(false) + ", serverSideEncryption: "
                + Optional.of(serverSideEncryption).orElse(false) + ", defaultBucket: "
                + Optional.of(defaultBucket).orElse(false);
    }

    public String getBucket() {
        return bucket;
    }

    public void setBucket(String bucket) {
        this.bucket = bucket;
    }

    public String getBucketType() {
        return bucketType;
    }

    public void setBucketType(String bucketType) {
        this.bucketType = bucketType;
    }

    public Boolean getClientSideEncryption() {
        return clientSideEncryption;
    }

    public void setClientSideEncryption(Boolean clientSideEncryption) {
        this.clientSideEncryption = clientSideEncryption;
    }

    public Boolean getServerSideEncryption() {
        return serverSideEncryption;
    }

    public void setServerSideEncryption(Boolean serverSideEncryption) {
        this.serverSideEncryption = serverSideEncryption;
    }

    public Boolean getDefaultBucket() {
        return defaultBucket;
    }

    public void setDefaultBucket(Boolean defaultBucket) {
        this.defaultBucket = defaultBucket;
    }

    public Boolean getArchiveBucket() {
        return archiveBucket;
    }

    public void setArchiveBucket(Boolean archiveBucket) {
        this.archiveBucket = archiveBucket;
    }
}
