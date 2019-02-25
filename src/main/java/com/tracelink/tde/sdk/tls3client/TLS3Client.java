package com.tracelink.tde.sdk.tls3client;

import com.tracelink.tde.api.context.S3Client;
import com.tracelink.tde.api.exceptions.HandlerErrorCode;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.sdk.functional.Try;
import com.tracelink.tde.sdk.utils.Utils;
import io.reactivex.Maybe;
import io.vertx.reactivex.core.Future;
import software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.profiles.ProfileFile;
import software.amazon.awssdk.profiles.ProfileFile.Type;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;

import java.io.File;

/**
 * Access client for S3 calls
 */
public class TLS3Client implements S3Client {

    private final S3AsyncClient s3;

    /**
     * Create a new s3client
     */
    public TLS3Client() {

        // Try to determine the credentials file
        File creds = Utils.findAwsCredentials();
        ProfileFile profileFile = ProfileFile.builder()
                .content(creds.toPath())
                .type(Type.CREDENTIALS)
                .build();

        final ProfileCredentialsProvider cred = ProfileCredentialsProvider.builder()
                .profileFile(profileFile)
                .build();

        s3 = S3AsyncClient.builder()
                .credentialsProvider(cred).region(Region.US_EAST_1).build();
    }

    @Override
    public byte[] getObject(String bucketName, String key) throws HttpCodedException {
        return Try.of(
                () -> Maybe.fromFuture(s3.getObject(
                    builder -> gorBuilder(bucketName, key, builder),
                    AsyncResponseTransformer.toBytes())
                    .toCompletableFuture())
                    .blockingGet())
                    .orElseThrow(this::mapException)
        .asByteArray();
    }

    @Override
    public void putObject(String bucketName, String key, byte[] bytes) throws HttpCodedException {
        Try.of(
                () -> Maybe.fromFuture(s3.putObject(
                        builder -> porBuilder(bucketName, key, builder),
                        AsyncRequestBody.fromBytes(bytes))
                        .toCompletableFuture())
                        .blockingGet())
                        .orElseThrow(this::mapException);
    }


    private GetObjectRequest.Builder gorBuilder(String bucketName, String key, GetObjectRequest.Builder gor) {
        return gor.key(key).bucket(bucketName);
    }

    private PutObjectRequest.Builder porBuilder(String bucketName, String key, PutObjectRequest.Builder por) {
        return por.key(key).bucket(bucketName);
    }

    private HttpCodedException mapException(Throwable error) {
        return new HttpCodedException(HandlerErrorCode._500_INTERNAL_SERVER_ERROR, error);
    }

}
