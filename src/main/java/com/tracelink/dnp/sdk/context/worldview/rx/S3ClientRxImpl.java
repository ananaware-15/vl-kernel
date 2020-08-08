package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.context.worldview.BaseS3Client;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import software.amazon.awssdk.core.BytesWrapper;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CompletedMultipartUpload;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectResponse;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;

import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

import static org.apache.commons.lang3.StringUtils.isEmpty;

@SuppressWarnings({"unused", "WeakerAccess"})
public class S3ClientRxImpl extends BaseS3Client implements S3ClientRx {

    // metrics - doesObjectExist
    private Counter doesObjectExistsCounter;
    private Timer doesObjectExistsTimer;

    // metrics - getObject
    private Counter getObjectCounter;
    private Timer getObjectTimer;

    // metrics - getObjectAsBytes
    private Counter getObjectAsBytesCounter;
    private Timer getObjectAsBytesTimer;

    // metrics - getObjectAsInputStream
    private Counter getObjectAsInputStreamCounter;
    private Timer getObjectAsInputStreamTimer;

    // metrics - getMetadata
    private Counter getMetadataCounter;
    private Timer getMetadataTimer;

    // metrics - putObject
    private Counter putObjectCounter;
    private Timer putObjectTimer;

    // metrics - putObjectAsBytes
    private Counter putObjectAsBytesCounter;
    private Timer putObjectAsBytesTimer;

    // metrics - updateObject
    private Counter updateObjectCounter;
    private Timer updateObjectTimer;

    // metrics - updateObjectAsBytes
    private Counter updateObjectAsBytesCounter;
    private Timer updateObjectAsBytesTimer;

    // metrics - deleteObject
    private Counter deleteObjectCounter;
    private Timer deleteObjectTimer;

    // metrics - deleteObjects
    private Counter deleteObjectsCounter;
    private Timer deleteObjectsTimer;

    // metrics - listObjects
    private Counter listObjectsCounter;
    private Timer listObjectsTimer;

    // metrics - listNextBatchOfObjects
    private Counter listNextBatchOfObjectsCounter;
    private Timer listNextBatchOfObjectsTimer;

    // metrics - getPresignedUrl
    private Counter getPresignedUrlCounter;
    private Timer getPresignedUrlTimer;

    // metrics - listObjects
    private Counter getPresignedObjectBytesCounter;
    private Timer getPresignedObjectBytesTimer;

    // metrics - createMultipartUpload
    private Counter createMultipartUploadCounter;
    private Timer createMultipartUploadTimer;

    // metrics - uploadPart
    private Counter uploadPartCounter;
    private Timer uploadPartTimer;

    // metrics - completeMultipartUpload
    private Counter completeMultipartUploadCounter;
    private Timer completeMultipartUploadTimer;

    // metrics - abortMultipartUpload
    private Counter abortMultipartUploadCounter;
    private Timer abortMultipartUploadTimer;

    /**
     * Constructor
     *
     * @param headers       event headers
     * @param clientConfig  {@link AwsClientConfiguration}
     * @param s3Client      Aws S3 client
     * @param s3AsyncClient Aws S3 async client
     * @param contextLogger context logger {@link ContextLogger}
     */
    public S3ClientRxImpl(
            EventHeaders headers,
            AwsClientConfiguration clientConfig,
            S3Client s3Client,
            S3AsyncClient s3AsyncClient,
            ContextLogger contextLogger) {
        super(headers, clientConfig, s3Client, s3AsyncClient, contextLogger);

        // init metric counters and timers
        doesObjectExistsCounter = DefaultMetricRegistry.instance()
                .counter(this.getClass(), "doesObjectExist", Pair.of("app", headers.appName()));
        doesObjectExistsTimer = DefaultMetricRegistry.instance()
                .timer(this.getClass(), "doesObjectExist", Pair.of("app", headers.appName()));

        getObjectCounter = DefaultMetricRegistry.instance()
                .counter(this.getClass(), "getObject", Pair.of("app", headers.appName()));
        getObjectTimer = DefaultMetricRegistry.instance()
                .timer(this.getClass(), "getObject", Pair.of("app", headers.appName()));

        getObjectAsBytesCounter = DefaultMetricRegistry.instance()
                .counter(this.getClass(), "getObjectAsBytes", Pair.of("app", headers.appName()));
        getObjectAsBytesTimer = DefaultMetricRegistry.instance()
                .timer(this.getClass(), "getObjectAsBytes", Pair.of("app", headers.appName()));

        getObjectAsInputStreamCounter = DefaultMetricRegistry.instance()
                .counter(this.getClass(), "getObjectAsInputStream", Pair.of("app", headers.appName()));
        getObjectAsInputStreamTimer = DefaultMetricRegistry.instance()
                .timer(this.getClass(), "getObjectAsInputStream", Pair.of("app", headers.appName()));

        getMetadataCounter = DefaultMetricRegistry.instance()
                .counter(this.getClass(), "getMetadata", Pair.of("app", headers.appName()));
        getMetadataTimer = DefaultMetricRegistry.instance()
                .timer(this.getClass(), "getMetadata", Pair.of("app", headers.appName()));

        putObjectCounter = DefaultMetricRegistry.instance()
                .counter(this.getClass(), "putObject", Pair.of("app", headers.appName()));
        putObjectTimer = DefaultMetricRegistry.instance()
                .timer(this.getClass(), "putObject", Pair.of("app", headers.appName()));

        putObjectAsBytesCounter = DefaultMetricRegistry.instance()
                .counter(this.getClass(), "putObjectAsBytes", Pair.of("app", headers.appName()));
        putObjectAsBytesTimer = DefaultMetricRegistry.instance()
                .timer(this.getClass(), "putObjectAsBytes", Pair.of("app", headers.appName()));

        updateObjectCounter = DefaultMetricRegistry.instance()
                .counter(this.getClass(), "updateObject", Pair.of("app", headers.appName()));
        updateObjectTimer = DefaultMetricRegistry.instance()
                .timer(this.getClass(), "updateObject", Pair.of("app", headers.appName()));

        updateObjectAsBytesCounter = DefaultMetricRegistry.instance()
                .counter(this.getClass(), "updateObjectAsBytes", Pair.of("app", headers.appName()));
        updateObjectAsBytesTimer = DefaultMetricRegistry.instance()
                .timer(this.getClass(), "updateObjectAsBytes", Pair.of("app", headers.appName()));

        deleteObjectCounter = DefaultMetricRegistry.instance()
                .counter(this.getClass(), "deleteObject", Pair.of("app", headers.appName()));
        deleteObjectTimer = DefaultMetricRegistry.instance()
                .timer(this.getClass(), "deleteObject", Pair.of("app", headers.appName()));

        deleteObjectsCounter = DefaultMetricRegistry.instance()
                .counter(this.getClass(), "deleteObjects", Pair.of("app", headers.appName()));
        deleteObjectsTimer = DefaultMetricRegistry.instance()
                .timer(this.getClass(), "deleteObjects", Pair.of("app", headers.appName()));

        listObjectsCounter = DefaultMetricRegistry.instance()
                .counter(this.getClass(), "listObjects", Pair.of("app", headers.appName()));
        listObjectsTimer = DefaultMetricRegistry.instance()
                .timer(this.getClass(), "listObjects", Pair.of("app", headers.appName()));

        listNextBatchOfObjectsCounter = DefaultMetricRegistry.instance()
                .counter(this.getClass(), "listNextBatchOfObjects", Pair.of("app", headers.appName()));
        listNextBatchOfObjectsTimer = DefaultMetricRegistry.instance()
                .timer(this.getClass(), "listNextBatchOfObjects", Pair.of("app", headers.appName()));

        getPresignedUrlCounter = DefaultMetricRegistry.instance()
                .counter(this.getClass(), "getPresignedUrl", Pair.of("app", headers.appName()));
        getPresignedUrlTimer = DefaultMetricRegistry.instance()
                .timer(this.getClass(), "getPresignedUrl", Pair.of("app", headers.appName()));

        getPresignedObjectBytesCounter = DefaultMetricRegistry.instance()
                .counter(this.getClass(), "getPresignedObjectBytes", Pair.of("app", headers.appName()));
        getPresignedObjectBytesTimer = DefaultMetricRegistry.instance()
                .timer(this.getClass(), "getPresignedObjectBytes", Pair.of("app", headers.appName()));

        createMultipartUploadCounter = DefaultMetricRegistry.instance()
                .counter(this.getClass(), "createMultipartUpload", Pair.of("app", headers.appName()));
        createMultipartUploadTimer = DefaultMetricRegistry.instance()
                .timer(this.getClass(), "createMultipartUpload", Pair.of("app", headers.appName()));

        uploadPartCounter = DefaultMetricRegistry.instance()
                .counter(this.getClass(), "uploadPart", Pair.of("app", headers.appName()));
        uploadPartTimer = DefaultMetricRegistry.instance()
                .timer(this.getClass(), "uploadPart", Pair.of("app", headers.appName()));

        completeMultipartUploadCounter = DefaultMetricRegistry.instance()
                .counter(this.getClass(), "completeMultipartUpload", Pair.of("app", headers.appName()));
        completeMultipartUploadTimer = DefaultMetricRegistry.instance()
                .timer(this.getClass(), "completeMultipartUpload", Pair.of("app", headers.appName()));

        abortMultipartUploadCounter = DefaultMetricRegistry.instance()
                .counter(this.getClass(), "abortMultipartUpload", Pair.of("app", headers.appName()));
        abortMultipartUploadTimer = DefaultMetricRegistry.instance()
                .timer(this.getClass(), "abortMultipartUpload", Pair.of("app", headers.appName()));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<Boolean> doesObjectExist(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.info(String.format("Invoked doesObjectExist on S3ClientRx, s3TypeEnum:%s, keyRelative:%s",
                s3TypeEnum, keyRelative));
        doesObjectExistsCounter.increment();
        return doesObjectExistsTimer
                .record(() -> Single.fromCallable(() -> super.doesObjectExistInternal(s3TypeEnum, keyRelative)));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<JsonObject> getObject(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.info(String.format("Invoked getObject on S3ClientRx, s3TypeEnum:%s, keyRelative:%s",
                s3TypeEnum, keyRelative));
        getObjectCounter.increment();
        return getObjectTimer
                .record(() ->
                        Try.of(() -> {
                            // handle empty relativeKey
                            if (isEmpty(keyRelative)) {
                                throw keyRelativeEmptyException();
                            }

                            String bucket = getBucketByType(s3TypeEnum);
                            String fullKey = generateKey(s3TypeEnum, keyRelative);
                            GetObjectRequest request = GetObjectRequest.builder()
                                    .bucket(bucket)
                                    .key(fullKey)
                                    .build();

                            CompletableFuture<ResponseBytes<GetObjectResponse>> completableFuture =
                                    s3AsyncClient.getObject(request, AsyncResponseTransformer.toBytes());

                            return RxUtils.fromFuture(completableFuture)
                                    .map(getObjectResponse -> {
                                        // construct the json object
                                        JsonObject jsonObject = new JsonObject();
                                        // get metadata
                                        Map<String, String> metadata = getObjectResponse.response().metadata();
                                        metadata.keySet().forEach(key -> {
                                            jsonObject.put(key, metadata.get(key));
                                        });
                                        // get object
                                        JsonObject data = JsonObject.fromJson(getObjectResponse.asUtf8String()).get();
                                        jsonObject.put("data", data);
                                        return jsonObject;
                                    });
                        }).get().toMaybe());
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<byte[]> getObjectAsBytes(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.info(String.format("Invoked getObjectAsBytes on S3ClientRx, s3TypeEnum:%s, keyRelative:%s",
                s3TypeEnum, keyRelative));
        getObjectAsBytesCounter.increment();
        return getObjectAsBytesTimer
                .record(() ->
                        Try.of(() -> {
                            // handle empty relativeKey
                            if (isEmpty(keyRelative)) {
                                throw keyRelativeEmptyException();
                            }

                            String bucket = getBucketByType(s3TypeEnum);
                            String fullKey = generateKey(s3TypeEnum, keyRelative);
                            GetObjectRequest request = GetObjectRequest.builder()
                                    .bucket(bucket)
                                    .key(fullKey)
                                    .build();

                            CompletableFuture<ResponseBytes<GetObjectResponse>> completableFuture =
                                    s3AsyncClient.getObject(request, AsyncResponseTransformer.toBytes());
                            return RxUtils.fromFuture(completableFuture)
                                    .map(BytesWrapper::asByteArray);
                        }).get().toMaybe());
    }

    @Override
    public Maybe<InputStream> getObjectAsInputStream(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.info(String.format("Invoked getObjectAsInputStream on S3ClientRx, s3TypeEnum:%s, keyRelative:%s",
                s3TypeEnum, keyRelative));
        getObjectAsInputStreamCounter.increment();
        return getObjectAsInputStreamTimer
                .record(() ->
                        Try.of(() -> {
                            // handle empty relativeKey
                            if (isEmpty(keyRelative)) {
                                throw keyRelativeEmptyException();
                            }

                            String bucket = getBucketByType(s3TypeEnum);
                            String fullKey = generateKey(s3TypeEnum, keyRelative);
                            GetObjectRequest request = GetObjectRequest.builder()
                                    .bucket(bucket)
                                    .key(fullKey)
                                    .build();

                            CompletableFuture<ResponseBytes<GetObjectResponse>> completableFuture =
                                    s3AsyncClient.getObject(request, AsyncResponseTransformer.toBytes());
                            return RxUtils.fromFuture(completableFuture)
                                    .map(BytesWrapper::asInputStream);
                        }).get().toMaybe());
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<Map<String, String>> getMetadata(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.info(String.format("Invoked getMetadata on S3ClientRx, s3TypeEnum:%s, keyRelative:%s",
                s3TypeEnum, keyRelative));
        getMetadataCounter.increment();
        return getMetadataTimer
                .record(() -> Try.of(() -> super.getObjectMetadataInternal(s3TypeEnum, keyRelative)).toMaybe());
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<PutObjectResponse> putObject(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            JsonObject jsonObject,
            S3Options s3Options) {
        contextLogger.info(String.format("Invoked putObject on S3ClientRx, s3TypeEnum:%s, keyRelative:%s",
                s3TypeEnum, keyRelative));
        putObjectCounter.increment();
        return putObjectTimer
                .record(() ->
                        Try.of(() -> {
                            // handle empty relativeKey
                            if (isEmpty(keyRelative)) {
                                throw keyRelativeEmptyException();
                            }

                            // get bytes
                            byte[] bytes = jsonObject.toString().getBytes();
                            // prepare metadata
                            Map<String, String> metadata = new HashMap<>();
                            s3Options.getMetadata()
                                    .keySet().forEach(key -> metadata.put(key, s3Options.getMetadata().get(key)));
                            // TODO: add ownerId to the metadata
                            return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                                    "application/octet-stream", metadata, false);
                        }).get()
                );
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<PutObjectResponse> putObjectAsBytes(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            byte[] bytes,
            S3Options s3Options) {
        contextLogger.info(String.format("Invoked putObjectAsBytes on S3ClientRx, s3TypeEnum:%s, keyRelative:%s",
                s3TypeEnum, keyRelative));
        putObjectAsBytesCounter.increment();
        return putObjectAsBytesTimer
                .record(() ->
                        Try.of(() -> {
                            // handle empty relativeKey
                            if (isEmpty(keyRelative)) {
                                throw keyRelativeEmptyException();
                            }

                            // prepare metadata
                            Map<String, String> metadata = new HashMap<>();
                            s3Options.getMetadata()
                                    .keySet().forEach(key -> metadata.put(key, s3Options.getMetadata().get(key)));
                            // TODO: add ownerId to the metadata
                            return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                                    "application/octet-stream", metadata, false);
                        }).get()
                );
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<PutObjectResponse> updateObject(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            JsonObject jsonObject,
            S3Options s3Options) {
        contextLogger.info(String.format("Invoked updateObject on S3ClientRx, s3TypeEnum:%s, keyRelative:%s",
                s3TypeEnum, keyRelative));
        updateObjectCounter.increment();
        return updateObjectTimer
                .record(() ->
                        Try.of(() -> {
                            // handle empty relativeKey
                            if (isEmpty(keyRelative)) {
                                throw keyRelativeEmptyException();
                            }

                            // get bytes
                            byte[] bytes = jsonObject.toString().getBytes();
                            // prepare metadata
                            Map<String, String> metadata = new HashMap<>();
                            s3Options.getMetadata()
                                    .keySet().forEach(key -> metadata.put(key, s3Options.getMetadata().get(key)));
                            // TODO: add ownerId to the metadata
                            return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                                    "application/octet-stream", metadata, true);
                        }).get()
                );
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<PutObjectResponse> updateObjectAsBytes(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            byte[] bytes,
            S3Options s3Options) {
        contextLogger.info(String.format("Invoked updateObjectAsBytes on S3ClientRx, s3TypeEnum:%s, keyRelative:%s",
                s3TypeEnum, keyRelative));
        updateObjectAsBytesCounter.increment();
        return updateObjectAsBytesTimer
                .record(() ->
                        Try.of(() -> {
                            // handle empty relativeKey
                            if (isEmpty(keyRelative)) {
                                throw keyRelativeEmptyException();
                            }

                            // prepare metadata
                            Map<String, String> metadata = new HashMap<>();
                            s3Options.getMetadata()
                                    .keySet().forEach(key -> metadata.put(key, s3Options.getMetadata().get(key)));
                            // TODO: add ownerId to the metadata
                            return putObjectInternal(s3TypeEnum, keyRelative, bytes,
                                    "application/octet-stream", metadata, true);
                        }).get()
                );
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<Boolean> deleteObject(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.info(String.format("Invoked deleteObject on S3ClientRx, s3TypeEnum:%s, keyRelative:%s",
                s3TypeEnum, keyRelative));
        deleteObjectCounter.increment();
        return deleteObjectTimer.record(() -> deleteObjectInternal(s3TypeEnum, keyRelative));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<List<String>> deleteObjects(S3TypeEnum s3TypeEnum, List<String> keyRelatives) {
        contextLogger.info(String.format("Invoked deleteObjects on S3ClientRx, s3TypeEnum:%s, keyRelatives:%s",
                s3TypeEnum, keyRelatives));
        deleteObjectsCounter.increment();
        return deleteObjectsTimer
                .record(() -> {
                    List<String> deletedKeys = new ArrayList<>();
                    return Try.of(() -> {
                        keyRelatives.forEach(keyRelative -> {
                            boolean deleteStatus = deleteObjectInternal(s3TypeEnum, keyRelative).blockingGet();
                            if (deleteStatus) {
                                deletedKeys.add(keyRelative);
                            }
                        });
                        return deletedKeys;
                    }).toSingle();
                });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<ListObjectsV2Response> listObjects(S3TypeEnum s3TypeEnum, String keyRelative, S3Options s3Options) {
        contextLogger.info(String.format("Invoked listObjects on S3ClientRx, s3TypeEnum:%s, keyRelative:%s",
                s3TypeEnum, keyRelative));
        listObjectsCounter.increment();
        return listObjectsTimer
                .record(() -> {
                    int maxKeysToList = s3Options.getMaxKeysToList();
                    if (maxKeysToList < 0 || maxKeysToList > 1000) {
                        maxKeysToList = 1000;
                    }

                    // handle empty relativeKey
                    if (isEmpty(keyRelative)) {
                        return Maybe.error(keyRelativeEmptyException());
                    }

                    return listObjectsInternal(s3TypeEnum, keyRelative, maxKeysToList, null);
                });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<ListObjectsV2Response> listNextBatchOfObjects(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            String continuationToken,
            S3Options s3Options) {
        contextLogger.info(String.format("Invoked listNextBatchOfObjects on S3ClientRx, s3TypeEnum:%s, keyRelative:%s",
                s3TypeEnum, keyRelative));
        listNextBatchOfObjectsCounter.increment();
        return listNextBatchOfObjectsTimer
                .record(() -> {
                    int maxKeysToList = s3Options.getMaxKeysToList();
                    if (maxKeysToList < 0 || maxKeysToList > 1000) {
                        maxKeysToList = 1000;
                    }

                    // handle empty relativeKey
                    if (isEmpty(keyRelative)) {
                        return Maybe.error(keyRelativeEmptyException());
                    }
                    return listObjectsInternal(s3TypeEnum, keyRelative, maxKeysToList, continuationToken);
                });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<String> getPresignedUrl(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            int signatureDurationInMinutes) {
        contextLogger.info(String.format("Invoked getPresignedUrl on S3ClientRx, s3TypeEnum:%s, keyRelative:%s",
                s3TypeEnum, keyRelative));
        getPresignedUrlCounter.increment();
        return getPresignedUrlTimer
                .record(() ->
                        Single.fromCallable(() -> super.getPresignedUrlInternal(s3TypeEnum,
                                keyRelative,
                                signatureDurationInMinutes)));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<byte[]> getPresignedObjectBytes(String presignedUrl) {
        contextLogger.info(
                String.format("Invoked getPresignedObjectBytes on S3ClientRx, presignedUrl:%s", presignedUrl));
        getPresignedObjectBytesCounter.increment();
        return getPresignedObjectBytesTimer
                .record(() ->
                        Single.fromCallable(() -> {
                            HttpRequest request = HttpRequest.newBuilder()
                                    .uri(new URI(presignedUrl))
                                    .GET()
                                    .build();

                            CompletableFuture<HttpResponse<InputStream>> response = HttpClient.newBuilder()
                                    .build()
                                    .sendAsync(request, HttpResponse.BodyHandlers.ofInputStream());

                            return IOUtils.toByteArray(response.get().body());
                        }));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<CreateMultipartUploadResponse> createMultipartUpload(S3TypeEnum s3TypeEnum, String keyRelative) {
        contextLogger.info(String.format("Invoked createMultipartUpload on S3ClientRx, s3TypeEnum:%s, keyRelative:%s",
                s3TypeEnum, keyRelative));
        createMultipartUploadCounter.increment();
        return createMultipartUploadTimer
                .record(() -> {
                    CompletableFuture<CreateMultipartUploadResponse> response =
                            s3AsyncClient.createMultipartUpload(CreateMultipartUploadRequest.builder()
                                    .bucket(getBucketByType(s3TypeEnum))
                                    .key(generateKey(s3TypeEnum, keyRelative))
                                    .build());
                    return RxUtils.fromFuture(response);
                });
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
        contextLogger.info(String.format(
                "Invoked uploadPart on S3ClientRx, s3TypeEnum:%s, keyRelative:%s, partNumber:%d, uploadId:%s",
                s3TypeEnum, keyRelative, partNumber, uploadId));
        uploadPartCounter.increment();
        return uploadPartTimer
                .record(() -> {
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
                });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<CompleteMultipartUploadResponse> completeMultipartUpload(S3TypeEnum s3TypeEnum,
                                                                           String keyRelative,
                                                                           Collection<CompletedPart> parts,
                                                                           String uploadId) {
        contextLogger.info(String.format(
                "Invoked completeMultipartUpload on S3ClientRx, s3TypeEnum:%s, keyRelative:%s, uploadId:%s",
                s3TypeEnum, keyRelative, uploadId));
        completeMultipartUploadCounter.increment();
        return completeMultipartUploadTimer
                .record(() -> {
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
                });
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<AbortMultipartUploadResponse> abortMultipartUpload(S3TypeEnum s3TypeEnum,
                                                                     String keyRelative,
                                                                     String uploadId) {
        contextLogger.info(String.format(
                "Invoked abortMultipartUpload on S3ClientRx, s3TypeEnum:%s, keyRelative:%s, uploadId:%s",
                s3TypeEnum, keyRelative, uploadId));
        abortMultipartUploadCounter.increment();
        return abortMultipartUploadTimer
                .record(() -> {
                    AbortMultipartUploadRequest abortMultipartUploadRequest =
                            AbortMultipartUploadRequest.builder()
                                    .bucket(getBucketByType(s3TypeEnum))
                                    .key(generateKey(s3TypeEnum, keyRelative))
                                    .uploadId(uploadId)
                                    .build();
                    CompletableFuture<AbortMultipartUploadResponse> response =
                            s3AsyncClient.abortMultipartUpload(abortMultipartUploadRequest);
                    return RxUtils.fromFuture(response);
                });
    }

    /**
     * internal implementation (should be used for internal calls)
     *
     * @param s3TypeEnum      s3TypeEnum
     * @param keyRelative     keyRelative
     * @param bytes           payload
     * @param contentEncoding contentEncoding
     * @param metadata        metadata
     * @param update          is an update operation
     * @return {@code Single<PutObjectResponse>}
     */
    private Single<PutObjectResponse> putObjectInternal(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            byte[] bytes,
            String contentEncoding,
            Map<String, String> metadata,
            Boolean update) {
        return doesObjectExist(s3TypeEnum, keyRelative)
                .flatMap(objectExists -> {
                    if (!objectExists || update) {
                        // prepare the request
                        String bucket = getBucketByType(s3TypeEnum);
                        String fullKey = generateKey(s3TypeEnum, keyRelative);
                        PutObjectRequest.Builder builderRequest = PutObjectRequest.builder()
                                .bucket(bucket)
                                .key(fullKey)
                                .contentLength((long) bytes.length)
                                .contentEncoding(contentEncoding)
                                .metadata(metadata);

                        // handle server side encryption
                        String bucketType = StringUtils.substringAfterLast(bucket, "-");
                        if (bucketMap.get(bucketType).getServerSideEncryption()) {
                            builderRequest.serverSideEncryption(ServerSideEncryption.AES256);
                        }

                        // build and execute the request
                        PutObjectRequest request = builderRequest.build();
                        RequestBody body = RequestBody.fromBytes(bytes);

                        CompletableFuture<PutObjectResponse> response =
                                s3AsyncClient.putObject(request, AsyncRequestBody.fromBytes(bytes));
                        return RxUtils.fromFuture(response);
                    } else {
                        return Single.error(new Exception("key already exists"));
                    }
                });
    }


    /**
     * internal implementation (should be used for internal calls)
     *
     * @param s3TypeEnum  s3TypeEnum
     * @param keyRelative keyRelative
     * @return {@code Single<Boolean>}
     */
    private Single<Boolean> deleteObjectInternal(S3TypeEnum s3TypeEnum, String keyRelative) {
        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Single.error(keyRelativeEmptyException());
        }

        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);
        if (doesObjectExist(bucket, fullKey)) {
            DeleteObjectRequest request = DeleteObjectRequest.builder()
                    .bucket(bucket)
                    .key(fullKey)
                    .build();

            CompletableFuture<DeleteObjectResponse> completableFuture = s3AsyncClient.deleteObject(request);
            return RxUtils.fromFuture(completableFuture)
                    .map(deleteObjectResponse -> true);
        } else {
            return Single.error(createNotFoundException(bucket, fullKey));
        }
    }


    /**
     * internal implementation of listObjects (should be used for internal calls)
     *
     * @param s3TypeEnum        s3TypeEnum
     * @param keyRelative       keyRelative
     * @param maxKeys           maxKeys
     * @param continuationToken continuationToken (null for listObjects)
     * @return {@code Maybe<ListObjectsV2Response>}
     */
    private Maybe<ListObjectsV2Response> listObjectsInternal(
            S3TypeEnum s3TypeEnum,
            String keyRelative,
            int maxKeys,
            String continuationToken) {
        ListObjectsV2Request.Builder requestBuilder = ListObjectsV2Request.builder()
                .bucket(getBucketByType(s3TypeEnum))
                .prefix(generateKey(s3TypeEnum, keyRelative))
                .delimiter(null)
                .maxKeys(maxKeys);

        // handling listNextBatchOfObjects case
        if (continuationToken != null) {
            requestBuilder.continuationToken(continuationToken);
        }

        CompletableFuture<ListObjectsV2Response> completableFuture =
                s3AsyncClient.listObjectsV2(requestBuilder.build());
        return RxUtils.fromFuture(completableFuture).toMaybe();
    }
}
