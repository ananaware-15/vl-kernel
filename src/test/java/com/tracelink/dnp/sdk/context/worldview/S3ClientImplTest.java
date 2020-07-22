package com.tracelink.dnp.sdk.context.worldview;

import cloud.localstack.docker.annotation.LocalstackDockerProperties;
import org.junit.Ignore;
import org.junit.Rule;
import org.junit.Test;
import org.junit.runner.RunWith;
import org.testcontainers.containers.localstack.LocalStackContainer;
import cloud.localstack.LocalstackTestRunner;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.ListBucketsRequest;

import static org.junit.Assert.assertEquals;
import static org.testcontainers.containers.localstack.LocalStackContainer.Service.S3;

@RunWith(LocalstackTestRunner.class)
@LocalstackDockerProperties(services = {"s3"})
public class S3ClientImplTest {
    @Rule
    public LocalStackContainer localstack = new LocalStackContainer()
            .withServices(S3);

    @Ignore
    @Test
    public void someTestMethod() {

        S3Client s3 = S3Client
                .builder()
                .endpointOverride(localstack.getEndpointOverride(S3))
                .credentialsProvider(StaticCredentialsProvider.create(AwsBasicCredentials.create(
                        localstack.getAccessKey(), localstack.getSecretKey()
                )))
                .region(Region.of(localstack.getRegion()))
                .build();
        s3.createBucket(b -> b.bucket("foo"));
        s3.putObject(b -> b.bucket("foo").key("bar"), RequestBody.fromBytes("baz".getBytes()));
        ListBucketsRequest listBucketsRequest = ListBucketsRequest.builder().build();
        assertEquals(s3.listBuckets(listBucketsRequest).buckets().size(), 1);
    }
}