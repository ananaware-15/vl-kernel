/*
 * Copyright (C) 2023. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.BadRequestException;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.exceptions.WvConfigException;
import com.tracelink.dnp.sdk.models.s3.DynamicS3;
import com.tracelink.dnp.sdk.models.s3.EphemeralS3;
import com.tracelink.dnp.sdk.models.s3.IS3Category;
import com.tracelink.dnp.sdk.models.s3.QuarantineS3;
import com.tracelink.dnp.sdk.models.s3.S3BucketConfiguration;
import com.tracelink.dnp.sdk.models.s3.S3Configuration;
import com.tracelink.dnp.sdk.models.s3.StaticS3;
import com.tracelink.dnp.sdk.models.s3.TransferS3;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.netty.channel.ChannelOption;
import io.reactivex.Maybe;
import io.reactivex.Single;
import io.vertx.reactivex.core.Vertx;
import org.apache.commons.io.IOUtils;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClient;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.GetObjectAttributesRequest;
import software.amazon.awssdk.services.s3.model.GetObjectAttributesResponse;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.ObjectAttributes;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;
import software.amazon.awssdk.services.s3.presigner.S3Presigner;
import software.amazon.awssdk.services.s3.presigner.model.GetObjectPresignRequest;
import software.amazon.awssdk.services.s3.presigner.model.PresignedGetObjectRequest;

import java.io.InputStream;
import java.net.URI;
import java.net.URISyntaxException;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.commons.lang3.StringUtils.isEmpty;
import static org.apache.commons.lang3.StringUtils.isNotEmpty;

/**
 * Class that holds the AWS S3 async client with increased concurrency, used
 * for making calls to write/read files on S3 in the Static bucket.
 */
public class MPFS3Client {
    private static final ConcurrentMap<AwsClientConfiguration, S3AsyncClient> ASYNC_CLIENT_MAP =
            Maps.newConcurrentMap();
    private static final ConcurrentMap<AwsClientConfiguration, S3Client> SYNC_CLIENT_MAP = Maps.newConcurrentMap();
    private static final ConcurrentMap<AwsClientConfiguration, S3Presigner> PRESIGNER_MAP = Maps.newConcurrentMap();
    private final S3AsyncClient s3AsyncClient;
    private final S3Client s3Client;
    private final S3Presigner s3Presigner;
    private final S3Configuration s3Configuration;
    private final Map<String, S3BucketConfiguration> bucketMap;
    private final String dynamicBucketName;
    private final String staticBucketName;
    private final String transferBucketName;
    private final Optional<TLMessagePipelineManager> pipelineManager;
    private final Optional<ContextLogger> contextLogger;
    private static final String TRANSFER_BUCKET_PREFIX = "transfer";
    private static final String AWS_HOST = ".amazonaws.com";
    private static final String RANGE_HEADER_FOR_EXIST_CHECK = "bytes=-1";
    public static final Integer PRESIGNED_URL_EXPIRATION_IN_MINS = 1;
    private static final List<Class<? extends IS3Category>> S3_BUCKET_TYPE_CLASSES = Lists.newArrayList(
            DynamicS3.class,
            StaticS3.class,
            EphemeralS3.class,
            TransferS3.class,
            QuarantineS3.class);

    /**
     * Constructor for MPFS3Client
     *
     * @param contextLogger Logger
     * @param moduleContext ModuleContext
     */
    public MPFS3Client(ContextLogger contextLogger, ModuleContext moduleContext) {
        this.pipelineManager = Optional.empty();
        this.contextLogger = Optional.of(contextLogger);
        AwsClientConfiguration awsClientConfiguration = AwsClientConfigRegistry
                .getConfig(contextLogger, moduleContext);
        this.s3Configuration = awsClientConfiguration.getS3Configuration();
        this.bucketMap = s3Configuration.getConfiguredBuckets().stream()
                .collect(Collectors.toMap(S3BucketConfiguration::getBucketName, Function.identity()));
        this.dynamicBucketName = getBucketName(DynamicS3.class);
        this.s3AsyncClient = ASYNC_CLIENT_MAP.computeIfAbsent(awsClientConfiguration, this::createS3AsyncClient);
        this.s3Client = SYNC_CLIENT_MAP.computeIfAbsent(awsClientConfiguration, this::createS3Client);
        this.s3Presigner = PRESIGNER_MAP.computeIfAbsent(awsClientConfiguration, this::createS3Presigner);
        this.staticBucketName = getBucketName(StaticS3.class);
        this.transferBucketName = getBucketName(S3TypeEnum.TRANSFER);
    }

    /**
     * Create asynchronous S3 Client
     *
     * @param awsClientConfiguration AWS related configuration
     * @return S3AsyncClient
     */
    private synchronized S3AsyncClient createS3AsyncClient(AwsClientConfiguration awsClientConfiguration) {
        getLogger().info("Creating S3 Async Client");
        return S3AsyncClient.builder()
                .credentialsProvider(awsClientConfiguration.getCredentialsProvider())
                .httpClientBuilder(NettyNioAsyncHttpClient.builder()
                        .connectionTimeout(Duration.ofSeconds(10))
                        .putChannelOption(ChannelOption.SO_KEEPALIVE, true)
                        .maxConcurrency(1024)
                        .connectionAcquisitionTimeout(Duration.ofSeconds(60))
                        .maxPendingConnectionAcquires(20_000))
                .overrideConfiguration(awsClientConfiguration.getClientOverrides())
                .region(awsClientConfiguration.getRegion())
                .build();
    }

    /**
     * Create synchronous S3 client
     *
     * @param awsClientConfiguration AWS related configuration
     * @return S3Client
     */
    private synchronized S3Client createS3Client(AwsClientConfiguration awsClientConfiguration) {
        getLogger().info("Creating S3 Client");
        return S3Client.builder()
                .credentialsProvider(awsClientConfiguration.getCredentialsProvider())
                .overrideConfiguration(awsClientConfiguration.getClientOverrides())
                .region(awsClientConfiguration.getRegion())
                .build();
    }

    /**
     * Create S3 presigner
     *
     * @param awsClientConfiguration AWS related configuration
     * @return S3Presigner
     */
    private synchronized S3Presigner createS3Presigner(AwsClientConfiguration awsClientConfiguration) {
        getLogger().info("Creating S3 Pre-signed Client");
        return S3Presigner.builder()
                .credentialsProvider(awsClientConfiguration.getCredentialsProvider())
                .region(awsClientConfiguration.getRegion())
                .build();
    }

    /**
     * Overloaded method that wraps its "sibling", by converting the Enum to the BucketType classes.
     *
     * @param s3TypeEnum s3 type enum
     * @return bucket name
     */
    private String getBucketName(S3TypeEnum s3TypeEnum) {
        switch (s3TypeEnum) {
            case TRANSFER:
                return getBucketName(TransferS3.class);
            case DYNAMIC:
                return getBucketName(DynamicS3.class);
            default:
                // For now we'll return the Static type for default.
                return getBucketName(StaticS3.class);
        }
    }

    /**
     * Get s3 bucket name based on the given bucket class.
     *
     * @param s3BucketClass S3 bucket class
     * @return S3 bucket name corresponding to given bucket class
     */
    private String getBucketName(Class<? extends IS3Category> s3BucketClass) {
        return getBucketNamesForS3TypeMap()
                .getOrDefault(s3BucketClass, Lists.newArrayList())
                .stream()
                .map(bucketName -> bucketMap.getOrDefault(bucketName, null))
                .filter(Objects::nonNull)
                .map(S3BucketConfiguration::getBucket)
                .findFirst()
                .orElse("");
    }

    private Map<Class<? extends IS3Category>, List<String>> getBucketNamesForS3TypeMap() {
        if (!s3Configuration.getS3Category2BucketMap().isEmpty()) {
            return s3Configuration.getS3Category2BucketMap();
        } else {
            Map<Class<? extends IS3Category>, List<String>> mapping = Maps.newHashMap();

            s3Configuration.getS3Category2BucketMappings().forEach(m -> {

                Try<Class<? extends IS3Category>> clazzTry = Try.of(() -> S3_BUCKET_TYPE_CLASSES.stream()
                        .filter(is3Category -> (Objects.equals(Optional.ofNullable(is3Category)
                                .map(Class::getSimpleName)
                                .orElse(""), m.getS3Category())))
                        .findFirst().orElseThrow(() -> new WvConfigException("s3Type class not found "
                                + m.getS3Category())));

                clazzTry.onSuccess(clazz -> mapping.put(clazz, m.getBucketList()));
            });

            s3Configuration.setS3Category2BucketMap(mapping);
            return mapping;
        }
    }

    /**
     * Writes a v2 message object to S3
     *
     * @param fullKey    Full key of object
     * @param bytes      the object in bytes
     * @param s3TypeEnum S3 bucket type where message object should be written
     * @return the result of the PutObject operation
     */
    public Single<PutObjectResponse> putObjectAsBytes(String fullKey, byte[] bytes, S3TypeEnum s3TypeEnum) {
        PutObjectRequest.Builder builderRequest = PutObjectRequest.builder()
                .serverSideEncryption(ServerSideEncryption.AES256)
                .bucket(getBucketName(s3TypeEnum))
                .key(fullKey)
                .contentLength((long) bytes.length)
                .contentEncoding("application/octet-stream");
        // build and execute the request
        PutObjectRequest request = builderRequest.build();
        CompletableFuture<PutObjectResponse> response =
                s3AsyncClient.putObject(request, AsyncRequestBody.fromBytes(bytes));
        return ScheduledRxUtils.singleFromFuture(response);
    }

    /**
     * Writes an object to S3 as an inputStream
     *
     * @param fullKey       Full key of object
     * @param inputStream   the object as an input stream
     * @param contentLength length of content in inputStream
     * @param contentType   type of content in inputStream
     * @param metadata      metadata to put with object
     * @return the result of the PutObject operation
     */
    private Maybe<PutObjectResponse> putObjectAsInputStream(String fullKey, InputStream inputStream,
                                                            long contentLength, String contentType,
                                                            Map<String, String> metadata) {
        // build the put object request
        PutObjectRequest.Builder builderRequest = PutObjectRequest.builder()
                .serverSideEncryption(ServerSideEncryption.AES256)
                .bucket(staticBucketName)
                .key(fullKey)
                .contentLength(contentLength)
                .contentEncoding(contentType);

        // if metadata is provided, add to request
        if (metadata != null && metadata.size() > 0) {
            builderRequest.metadata(metadata);
        }

        // using a sync client to get the input stream of the object (stream not available in async client)
        // since it is a blocking call, executing it with a different thread
        return Vertx.vertx().rxExecuteBlocking(promise ->
                        Try.of(() -> s3Client.putObject(builderRequest.build(),
                                        RequestBody.fromInputStream(inputStream, contentLength)))
                                .onSuccess(putObjectResponse -> Try.run(inputStream::close)
                                        .andFinally(() -> promise.complete(putObjectResponse)).get())
                                .onFailure(promise::fail))
                .map(o -> (PutObjectResponse) o);
    }

    /**
     * Copy s3 object from given sourcePresignedUrl to target destination s3 location in the static bucket.
     *
     * @param sourcePresignedUrl PresignedUrl of object to copy
     * @param destinationFullKey S3 location to copy object
     * @param ownerId            OwnerId to store in metadata of copied object
     * @return the contentLength of the copied file.
     */
    public Single<Long> copyPresignedUrl(String sourcePresignedUrl, String destinationFullKey,
                                                      String ownerId) {
        return Single.fromCallable(() -> {
            HttpRequest request = HttpRequest.newBuilder().uri(new URI(sourcePresignedUrl)).GET().build();
            CompletableFuture<HttpResponse<InputStream>> response = HttpClient.newBuilder().build()
                    .sendAsync(request, HttpResponse.BodyHandlers.ofInputStream());
            return response.get();
        }).flatMap(httpResponse -> {
            int statusCode = httpResponse.statusCode();
            if (statusCode != 200) {
                String body = IOUtils.toString(httpResponse.body(), StandardCharsets.UTF_8);
                String excMessage =
                        String.format("Got back status %s when attempted to read the pre-signed url object."
                                + " Message - %s", statusCode, body);
                return Single.error(new BadRequestException(excMessage));
            }

            // get the content length and type from the response header
            Optional<String> contentLengthInStr = httpResponse.headers().firstValue("Content-Length");
            long contentLength = Long.parseLong(contentLengthInStr.orElse("0"));
            Optional<String> contentType = httpResponse.headers().firstValue("Content-Type");
            // set the ownerId in the metadata
            Map<String, String> metadata = new HashMap<>();
            metadata.put("owner_id", ownerId);

            return putObjectAsInputStream(destinationFullKey, httpResponse.body(), contentLength,
                    contentType.orElse(""), metadata).map(ign -> contentLength).toSingle();
        });
    }

    /**
     * Generate pre-signed url for given s3 file.
     *
     * @param sourceS3Key S3 location to generate pre-signedurl for.
     * @return Generated pre-signed url.
     * @throws URISyntaxException If generated a bad presigned url
     */
    public String generatePresignedUrl(String sourceS3Key) throws URISyntaxException {
        return generatePresignedUrlBucket(sourceS3Key, staticBucketName);
    }

    /**
     * Generate pre-signed url for given s3 file.
     *
     * @param sourceS3Key S3 location to generate pre-signedurl for.
     * @return Generated pre-signed url.
     * @throws URISyntaxException If generated a bad presigned url
     */
    public String generatePresignedUrlTransfer(String sourceS3Key) throws URISyntaxException {
        return generatePresignedUrlBucket(sourceS3Key, getBucketName(TransferS3.class));
    }

    /**
     * Generate pre-signed url for given s3 file.
     *
     * @param sourceS3Key   S3 location to generate pre-signedurl for.
     * @param bucket        S3 bucket to generate pre-signedurl for.
     * @return Generated pre-signed url.
     * @throws URISyntaxException If generated a bad presigned url
     */
    public String generatePresignedUrlBucket(String sourceS3Key, String bucket) throws URISyntaxException {
        GetObjectRequest getObjectRequest = GetObjectRequest.builder()
                .bucket(bucket)
                .key(sourceS3Key)
                .build();
        GetObjectPresignRequest getObjectPresignRequest = GetObjectPresignRequest.builder()
                .getObjectRequest(getObjectRequest)
                .signatureDuration(Duration.ofMinutes(PRESIGNED_URL_EXPIRATION_IN_MINS))
                .build();
        PresignedGetObjectRequest presignedRequest = s3Presigner.presignGetObject(getObjectPresignRequest);
        return presignedRequest.url().toURI().toString();
    }

    /**
     * Reads a v2 message file from S3
     *
     * @param fullS3Key full s3 key of object to read from s3
     * @return Single of GetObjectResponse
     */
    public Single<ResponseBytes<GetObjectResponse>> readV2MessageFromS3(String fullS3Key) {
        // handle empty fullS3Key
        if (isEmpty(fullS3Key)) {
            return Single.error(new IllegalArgumentException("fullS3Key cannot be empty"));
        }
        GetObjectRequest.Builder builder = GetObjectRequest.builder()
                .bucket(staticBucketName)
                .key(fullS3Key);

        CompletableFuture<ResponseBytes<GetObjectResponse>> completableFuture =
                s3AsyncClient.getObject(builder.build(), AsyncResponseTransformer.toBytes());

        return ScheduledRxUtils.singleFromFuture(completableFuture);
    }

    /**
     * Reads a v2 message file from S3
     *
     * @param fullS3Key full s3 key of object to read from s3
     * @param versionId version of object to read from s3
     * @return Single of GetObjectResponse
     */
    public Single<ResponseBytes<GetObjectResponse>> readV2MessageFromS3(String fullS3Key, String versionId) {
        // handle empty fullS3Key
        if (isEmpty(fullS3Key)) {
            return Single.error(new IllegalArgumentException("fullS3Key cannot be empty"));
        }
        GetObjectRequest.Builder builder = GetObjectRequest.builder()
                .bucket(staticBucketName)
                .key(fullS3Key);
        if (isNotEmpty(versionId)) {
            builder.versionId(versionId);
        }

        CompletableFuture<ResponseBytes<GetObjectResponse>> completableFuture =
                s3AsyncClient.getObject(builder.build(), AsyncResponseTransformer.toBytes());

        return ScheduledRxUtils.singleFromFuture(completableFuture);
    }

    /**
     * Checks if the given key exists in the s3 bucket expected for the given host and key
     *
     * @param s3Host    S3 host where object should exist
     * @param fullS3Key S3 Key to check if it exists
     * @return Single of true if an object exists in the expected MPF S3 bucket type with the given key, false otherwise
     */
    public Single<Boolean> doesObjectExistInMpfS3(String s3Host, String fullS3Key) {
        getLogger().debug(() -> "doesObjectExist invoked for key " + fullS3Key + " with host " + s3Host);
        return Single.fromCallable(() -> isEmpty(fullS3Key)).flatMap(isEmpty -> isEmpty
                ? Single.just(false)
                : Single.fromCallable(() ->
                        fullS3Key.startsWith(TRANSFER_BUCKET_PREFIX) ? transferBucketName : staticBucketName)
                .flatMap(bucketNameExpectedForPath ->
                        (!(s3Host.startsWith(bucketNameExpectedForPath) && s3Host.endsWith(AWS_HOST)))
                                ? Single.just(false)
                                : doesObjectExist(fullS3Key, bucketNameExpectedForPath)));
    }

    private Single<Boolean> doesObjectExist(String fullS3Key, String bucketName) {
        return ScheduledRxUtils.singleFromFuture(s3AsyncClient.getObject(GetObjectRequest.builder()
                                .range(RANGE_HEADER_FOR_EXIST_CHECK)
                                .bucket(bucketName).key(fullS3Key).build(),
                        AsyncResponseTransformer.toBytes()))
                .flatMap(response -> Single.just(true))
                .onErrorResumeNext(ex -> {
                    if (ex instanceof NoSuchKeyException || (ex.getMessage() != null
                            && (ex.getMessage().contains(NoSuchKeyException.class.getSimpleName())))
                    ) {
                        return Single.just(false);
                    } else {
                        return Single.error(ex);
                    }
                });
    }


    /**
     * Get attributes of s3 object
     *
     * @param key   key to get
     * @return      Single getObjectAttributesResponse
     */
    public Single<GetObjectAttributesResponse> getObjectAttributes(String key) {
        GetObjectAttributesRequest request = GetObjectAttributesRequest.builder().key(key)
                .bucket(staticBucketName).objectAttributes(ObjectAttributes.OBJECT_SIZE).build();
        CompletableFuture<GetObjectAttributesResponse> completableFuture =
                s3AsyncClient.getObjectAttributes(request);

        return ScheduledRxUtils.singleFromFuture(completableFuture);
    }

    private ContextLogger getLogger() {
        return pipelineManager.isPresent() ? pipelineManager.get().getContextLogger() : contextLogger.get();
    }
}
