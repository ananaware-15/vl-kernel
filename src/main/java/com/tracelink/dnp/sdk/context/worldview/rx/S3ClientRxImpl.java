package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.TLContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.policy.rx.PolicyClientRx;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.ForbiddenException;
import com.tracelink.dnp.sdk.context.worldview.BaseS3Client;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.exceptions.UnauthorizedException;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.utils.schema.SchemaValidator;
import io.reactivex.Maybe;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import software.amazon.awssdk.core.BytesWrapper;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest.Builder;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.Collection;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.apache.commons.lang3.StringUtils.isEmpty;

@SuppressWarnings({"unused", "WeakerAccess"})
public class S3ClientRxImpl extends BaseS3Client implements S3ClientRx {

    private SchemaValidator schemaValidator;
    private DnpContextRx dnpContextRx;
    private static final String PRESIGN_URL_POLICYNAME = "worldview.presignedURLpolicy";

    /**
     * Rx Concrete S3Client Constructor
     * @param vertx Vertx instance
     * @param dataspace DNP dataspace
     * @param application DNP Application
     * @param s3Client AWS S3Client
     * @param s3AsyncClient AWS S3AsyncClient
     * @param clientConfig {@link AwsClientConfiguration}
     * @param contextLogger Shared Logger {@link ContextLogger}
     * @param schemaValidator SchemaValidator instance to validate modeled objects against the provided schema
     * @param dnpContextRx the DnpContextRx information to use for this instance
     */
    public S3ClientRxImpl(
            Vertx vertx,
            String dataspace,
            String application,
            S3Client s3Client,
            S3AsyncClient s3AsyncClient,
            AwsClientConfiguration clientConfig,
            ContextLogger contextLogger,
            SchemaValidator schemaValidator,
            DnpContextRx dnpContextRx) {
        super(vertx, dataspace, application, s3Client, s3AsyncClient, clientConfig, contextLogger);
        this.schemaValidator = schemaValidator;
        this.dnpContextRx = dnpContextRx;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<Boolean> doesObjectExist(S3TypeEnum s3TypeEnum, String keyRelative) {
        return doesObjectExist(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative));
    }

    /**
     * internal implementation CREATE  (Should be used for internal calls)
     * @param bucket S3 bucket
     * @param fullKey prefix + keyRelative
     * @param inputStream payload
     * @return {@code Maybe<PutObjectResponse>} Maybe.empty() means object doesn't exist
     */
    private Single<PutObjectResponse> putObject(
            String bucket, String fullKey, InputStream inputStream, String contentEncoding, Boolean update) {

        return doesObjectExist(bucket, fullKey)
                .flatMap(existed -> {
                    if (!existed || (existed && update)) {
                        return Try.of(inputStream::available)
                                .map(Integer::toUnsignedLong)
                                .map(contentLength -> {
                                    Builder builderRequest = PutObjectRequest.builder()
                                            .bucket(bucket)
                                            .key(fullKey)
                                            .contentLength(contentLength)
                                            .contentEncoding(contentEncoding);

                                    /*
                                        Handle special case for SSE
                                     */
                                    String bucketType = StringUtils.substringAfterLast(bucket, "-");
                                    if (bucketMap.get(bucketType).getServerSideEncryption()) {
                                        builderRequest
                                                .serverSideEncryption(ServerSideEncryption.AES256);

                                    }
                                    PutObjectRequest request = builderRequest.build();
                                    RequestBody body = RequestBody.fromInputStream(inputStream, contentLength);

                                    return s3Client.putObject(request, body);

                                }).toSingle();
                    } else {
                        return Single.error(new IllegalArgumentException(
                                "Object already existed. Please set the update flag to overwrite"));
                    }
                });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<PutObjectResponse> putObject(S3TypeEnum s3TypeEnum, String keyRelative, InputStream inputStream) {
        return putObject(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative), inputStream,
                "application/octet-stream", false);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<PutObjectResponse> putString(S3TypeEnum s3TypeEnum, String keyRelative, String input) {
        if (!isEmpty(input) && !isEmpty(keyRelative)) {
            InputStream inputStream = new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8));
            Long length = Integer.toUnsignedLong(input.getBytes(StandardCharsets.UTF_8).length);

            return putObject(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative), inputStream,
                    "text/plain", false);
        }
        return Single.error(new IllegalArgumentException("input and keyRelative cannot be empty"));
    }

    /**
     * internal implementation GET/READ (Should be used for internal calls)
     * @param bucket S3 bucket
     * @param fullKey prefix + keyRelative
     * @return {@code Maybe<ResponseBytes<GetObjectResponse>} Maybe.empty() means object doesn't exist
     *
     */
    private Maybe<ResponseBytes<GetObjectResponse>> getObject(String bucket, String fullKey) {
        Maybe<ResponseBytes<GetObjectResponse>> retVal = Maybe.empty();
        if (!isEmpty(fullKey)) {
            GetObjectRequest request = GetObjectRequest.builder()
                    .bucket(bucket)
                    .key(fullKey)
                    .build();

            retVal = Try.of(() -> s3Client.getObject(request, ResponseTransformer.toBytes())).toMaybe();
        }
        return retVal;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<ResponseBytes<GetObjectResponse>> getObject(S3TypeEnum s3TypeEnum, String keyRelative) {
        return getObject(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<String> getString(S3TypeEnum s3TypeEnum, String keyRelative) {
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);

        return doesObjectExist(bucket, fullKey)
                .flatMapMaybe(existed -> {
                    if (existed) {
                        return Try.of(() -> getObject(bucket, fullKey)
                                .map(BytesWrapper::asInputStream)
                                .map(is -> IOUtils.toString(is, Charset.defaultCharset()))).get();
                    } else {
                        return Maybe.empty();
                    }
                });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<InputStream> getInputStream(S3TypeEnum s3TypeEnum, String keyRelative) {
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);

        return doesObjectExist(bucket, fullKey)
                .flatMapMaybe(existed -> {
                    if (existed) {
                        return Try.of(() -> getObject(bucket, fullKey)
                                .map(BytesWrapper::asInputStream)).get();
                    } else {
                        return Maybe.empty();
                    }
                });
    }

    /**
     * {@inheritDoc}
     */
    private Single<PutObjectResponse> updateObject(
            String bucket, String fullKey, InputStream inputStream, String contentEncoding) {

        return doesObjectExist(bucket, fullKey)
                .flatMap(existed -> {
                    if (existed) {
                        return putObject(bucket, fullKey, inputStream, contentEncoding, true);
                    } else {
                        return Single.error(createNotFoundException(bucket, fullKey));
                    }
                });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<PutObjectResponse> updateObject(
            S3TypeEnum s3TypeEnum, String keyRelative, InputStream inputStream) {
        return updateObject(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative), inputStream,
                "application/octet-stream");
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<PutObjectResponse> updateString(S3TypeEnum s3TypeEnum, String keyRelative, String input) {
        if (input != null) {
            InputStream inputStream = new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8));
            return updateObject(
                    getBucketByType(s3TypeEnum),
                    generateKey(s3TypeEnum, keyRelative), inputStream, "text/plain");
        }
        return Single.error(new IllegalArgumentException("input and keyRelative cannot be empty"));
    }

    /**
     * {@inheritDoc}
     * @return Maybe {@link ListObjectsV2Response}
     */
    @Override
    public Maybe<ListObjectsV2Response> listObjects(S3TypeEnum s3TypeEnum, String keyRelative) {

        Maybe<ListObjectsV2Response> retVal = Maybe.empty();
        if (!isEmpty(keyRelative)) {
            ListObjectsV2Request request = ListObjectsV2Request.builder()
                    .bucket(getBucketByType(s3TypeEnum))
                    .prefix(generateKey(s3TypeEnum, keyRelative))
                    .delimiter(null)
                    .maxKeys(1000)
                    .build();

            retVal = Try.of(() -> s3Client.listObjectsV2(request)).toMaybe();
        }
        return retVal;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<ListObjectsV2Response> listNextBatchOfObjects(S3TypeEnum s3TypeEnum, String keyRelative,
                                                               String continuationToken) {

        Maybe<ListObjectsV2Response> retVal = Maybe.empty();
        if (continuationToken != null) {
            ListObjectsV2Request request = ListObjectsV2Request.builder()
                    .bucket(getBucketByType(s3TypeEnum))
                    .prefix(generateKey(s3TypeEnum, keyRelative))
                    .continuationToken(continuationToken)
                    .delimiter(null)
                    .maxKeys(1000)
                    .build();

            retVal = Try.of(() -> s3Client.listObjectsV2(request)).toMaybe();
        }

        return retVal;
    }

    /**
     * public wrapper for DELETE
     * @param s3TypeEnum s3 compartment type
     * @param keyRelative user-specified key suffix
     * @return {@code Maybe<Boolean>} Maybe.empty() means object doesn't exist
     */
    @Override
    public Single<Boolean> delObject(S3TypeEnum s3TypeEnum, String keyRelative) {

        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);
        return doesObjectExist(bucket, fullKey)
                .flatMap(existed -> {
                    if (existed) {
                        DeleteObjectRequest request = DeleteObjectRequest.builder()
                                .bucket(bucket)
                                .key(fullKey)
                                .build();
                        return Single.fromCallable(() -> s3Client.deleteObject(request))
                                .map(resp -> true);
                    } else {
                        return Single.error(createNotFoundException(bucket, fullKey));
                    }
                });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<PutObjectResponse> putObjectBytes(S3TypeEnum s3TypeEnum, String keyRelative, byte[] bytes) {
        return Try.of(() -> s3AsyncClient.putObject(
                builder -> porBuilder(
                        getBucketByType(s3TypeEnum),
                        generateKey(s3TypeEnum, keyRelative),
                        builder),
                AsyncRequestBody.fromBytes(bytes)).get()).toSingle();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<byte[]> getObjectBytes(S3TypeEnum s3TypeEnum, String keyRelative) {
        return Try.of(() -> s3AsyncClient.getObject(
                builder -> gorBuilder(
                        getBucketByType(s3TypeEnum),
                        generateKey(s3TypeEnum, keyRelative),
                        builder),
                AsyncResponseTransformer.toBytes()).get().asByteArray()).toMaybe();
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<String> getPresignedUrl(S3TypeEnum s3TypeEnum, String keyRelative, int signatureDurationInMinutes) {
        return verifyPolicy(PRESIGN_URL_POLICYNAME)
                .filter(b -> b)
                .switchIfEmpty(Single.error(new ForbiddenException("caller is not authorized to run getPresignedUrl")))
                .flatMap(x -> super.getPresignedUrlInternal(s3TypeEnum, keyRelative,
                                                            signatureDurationInMinutes));
    }


    public Single<Boolean> verifyPolicy(String policyName) {
        if ( dnpContextRx == null ) {
            throw new IllegalStateException("DnpContextRx is null but this operation is dependent on it");
        }
        if ( dnpContextRx.policy() != null ) {
            return dnpContextRx.policy().verify(policyName);
        }
        return Single.just(false);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<byte[]> getPresignedObjectBytes(String presignedUrl) {
        return Single.fromCallable(() -> {
            HttpRequest request = HttpRequest.newBuilder()
                    .uri(new URI(presignedUrl))
                    .GET()
                    .build();

            CompletableFuture<HttpResponse<InputStream>> response = HttpClient.newBuilder()
                    .build()
                    .sendAsync(request, HttpResponse.BodyHandlers.ofInputStream());

            return IOUtils.toByteArray(response.get().body());
        });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<CreateMultipartUploadResponse> createMultipartUpload(S3TypeEnum s3TypeEnum, String keyRelative) {
        CompletableFuture<CreateMultipartUploadResponse> response =
                s3AsyncClient.createMultipartUpload(CreateMultipartUploadRequest.builder()
                        .bucket(getBucketByType(s3TypeEnum))
                        .key(generateKey(s3TypeEnum, keyRelative))
                        .build());

        return RxUtils.fromFuture(response);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<CompletedPart> uploadPart(S3TypeEnum s3TypeEnum,
                                            String keyRelative,
                                            ByteBuffer buffer,
                                            Integer partNumber,
                                            String uploadId) {
        CompletableFuture<CompletedPart> part =
                s3AsyncClient.uploadPart(UploadPartRequest.builder()
                        .bucket(getBucketByType(s3TypeEnum))
                        .key(generateKey(s3TypeEnum, keyRelative))
                        .uploadId(uploadId)
                        .partNumber(partNumber)
                        .build(), AsyncRequestBody.fromByteBuffer(buffer))
                        .thenApply(response -> CompletedPart.builder()
                                .partNumber(partNumber)
                                .eTag(response.eTag())
                                .build());

        return RxUtils.fromFuture(part);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<CompleteMultipartUploadResponse> completeMultipartUpload(S3TypeEnum s3TypeEnum,
                                                                           String keyRelative,
                                                                           Collection<CompletedPart> parts,
                                                                           String uploadId) {
        CompleteMultipartUploadRequest completeMultipartUploadRequest =
                CompleteMultipartUploadRequest.builder()
                        .bucket(getBucketByType(s3TypeEnum))
                        .key(generateKey(s3TypeEnum, keyRelative))
                        .uploadId(uploadId)
                        .multipartUpload(CompletedMultipartUpload.builder().parts(parts).build())
                        .build();

        CompletableFuture<CompleteMultipartUploadResponse> response =
                s3AsyncClient.completeMultipartUpload(completeMultipartUploadRequest);

        return RxUtils.fromFuture(response);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<AbortMultipartUploadResponse> abortMultipartUpload(S3TypeEnum s3TypeEnum,
                                                                     String keyRelative,
                                                                     String uploadId) {
        AbortMultipartUploadRequest abortMultipartUploadRequest =
                AbortMultipartUploadRequest.builder()
                        .bucket(getBucketByType(s3TypeEnum))
                        .key(generateKey(s3TypeEnum, keyRelative))
                        .uploadId(uploadId)
                        .build();

        CompletableFuture<AbortMultipartUploadResponse> response =
                s3AsyncClient.abortMultipartUpload(abortMultipartUploadRequest);

        return RxUtils.fromFuture(response);
    }
}
