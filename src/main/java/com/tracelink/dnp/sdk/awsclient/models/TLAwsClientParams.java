package com.tracelink.dnp.sdk.awsclient.models;

import com.tracelink.dnp.sdk.models.s3.S3Configuration;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.regions.Region;

@Deprecated
public class TLAwsClientParams {

    private DefaultCredentialsProvider awsCredentialsProvider;
    private ClientOverrideConfiguration clientConfiguration;
    private Region defaultRegion;
    private S3Configuration s3Configuration;

    public DefaultCredentialsProvider getAwsCredentialsProvider() {
        return awsCredentialsProvider;
    }

    public void setAwsCredentialsProvider(DefaultCredentialsProvider awsCredentialsProvider) {
        this.awsCredentialsProvider = awsCredentialsProvider;
    }

    public ClientOverrideConfiguration getClientConfiguration() {
        return clientConfiguration;
    }

    public void setClientConfiguration(ClientOverrideConfiguration clientConfiguration) {
        this.clientConfiguration = clientConfiguration;
    }

    public Region getDefaultRegion() {
        return defaultRegion;
    }

    public void setDefaultRegion(Region defaultRegion) {
        this.defaultRegion = defaultRegion;
    }

    public S3Configuration getS3Configuration() {
        return s3Configuration;
    }

    public void setS3Configuration(S3Configuration s3Configuration) {
        this.s3Configuration = s3Configuration;
    }
}