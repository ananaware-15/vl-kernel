package com.tracelink.tde.sdk.awsclient.models;

import com.fasterxml.jackson.annotation.JsonProperty;

import java.util.Optional;

public class S3BucketConfiguration {

    @JsonProperty
    private String bucket = "";

    @JsonProperty
    private String bucketName = "";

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
     * @param bucketName - Bucket category
     * @param clientSideEncryption - hasClientSideEncryption
     * @param serverSideEncryption - hasServerSideEncryption
     * @param defaultBucket - Is default bucket
     * @param archiveBucket - Is archive bucket
     */
    public S3BucketConfiguration(String bucket, String bucketName, Boolean clientSideEncryption,
                                 Boolean serverSideEncryption, Boolean defaultBucket, Boolean archiveBucket) {
        this.bucket = bucket;
        this.bucketName = bucketName;
        this.clientSideEncryption = clientSideEncryption;
        this.serverSideEncryption = serverSideEncryption;
        this.defaultBucket = defaultBucket;
        this.archiveBucket = archiveBucket;
    }

    @Override
    public String toString() {
        return "bucketName: " + bucketName + ", bucket: " + bucket + ", clientSideEncryption: "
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

    public String getBucketName() {
        return bucketName;
    }

    public void setBucketName(String bucketName) {
        this.bucketName = bucketName;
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
