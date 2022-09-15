/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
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
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.netty.channel.ChannelOption;
import io.reactivex.Single;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.http.nio.netty.NettyNioAsyncHttpClient;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentMap;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.commons.lang3.StringUtils.isEmpty;

/**
 * Class that holds the AWS S3 async client with increased concurrency, used
 * for making calls to write/read files on S3 in the Dynamic bucket.
 */
public class MPFS3Client {

    private static final ConcurrentMap<AwsClientConfiguration, S3AsyncClient> CLIENT_MAP = Maps.newConcurrentMap();
    private final S3AsyncClient s3AsyncClient;
    private final S3Configuration s3Configuration;
    private final Map<String, S3BucketConfiguration> bucketMap;
    private final String dynamicBucketName;
    private final String staticBucketName;

    private static final List<Class<? extends IS3Category>> S3_BUCKET_TYPE_CLASSES = Lists.newArrayList(
            DynamicS3.class,
            StaticS3.class,
            EphemeralS3.class,
            TransferS3.class,
            QuarantineS3.class);

    /**
     * Constructor for MPFS3Client
     *
     * @param contextLogger the contextLogger
     * @param moduleContext the moduleContext
     */
    public MPFS3Client(ContextLogger contextLogger, ModuleContext moduleContext) {
        AwsClientConfiguration awsClientConfiguration = AwsClientConfigRegistry.getConfig(contextLogger, moduleContext);
        this.s3Configuration = awsClientConfiguration.getS3Configuration();
        this.bucketMap = s3Configuration.getConfiguredBuckets().stream()
                .collect(Collectors.toMap(S3BucketConfiguration::getBucketName, Function.identity()));
        this.dynamicBucketName = getBucketName(DynamicS3.class);
        this.s3AsyncClient = CLIENT_MAP.computeIfAbsent(awsClientConfiguration, this::createS3Client);
        this.staticBucketName = getBucketName(StaticS3.class);
    }

    private S3AsyncClient createS3Client(AwsClientConfiguration awsClientConfiguration) {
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
     * Generate an MPF V1 S3 Key.
     *
     * @param keyRelative Key relative
     * @param dataspace   Data space
     * @return String key
     * @deprecated Only for V1. For V2 use {@link MPFS3Client#generateKeyV2(String, String, String, String)}
     */
    @Deprecated
    protected String generateKeyV1(String keyRelative, String dataspace) {
        String delimiter = "/";
        return String.join(delimiter,
                S3TypeEnum.DYNAMIC.toString().toLowerCase(),
                dataspace,
                GlobalConstants.MPF_SYSTEM_NAME,
                keyRelative
        );
    }

    /**
     * Generates an s3 key for a v2 message.
     *
     * @param keyRelative   Message processing ID
     * @param ownerId       the ownerId of the message
     * @param publishedDate date message was published
     * @param dataspace     data space
     * @return String key
     */
    protected static String generateKeyV2(String keyRelative, String ownerId, String publishedDate,
                                          String dataspace) {
        String delimiter = "/";
        return String.join(delimiter,
                S3TypeEnum.STATIC.toString().toLowerCase(),
                dataspace,
                GlobalConstants.MPF_SYSTEM_NAME,
                publishedDate,
                ownerId,
                keyRelative
        );
    }

    /**
     * Writes an v1 message object to S3
     *
     * @param keyRelative the key
     * @param bytes       the object in bytes
     * @param dataspace   the dataspace
     * @return the result of the PutObject operation
     */
    public Single<PutObjectResponse> putObjectAsBytes(String keyRelative, byte[] bytes, String dataspace) {
        String fullKey = generateKeyV1(keyRelative, dataspace);
        PutObjectRequest.Builder builderRequest = PutObjectRequest.builder()
                .serverSideEncryption(ServerSideEncryption.AES256)
                .bucket(dynamicBucketName)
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
     * Writes a v2 message object to S3
     *
     * @param fullKey Full key of object
     * @param bytes   the object in bytes
     * @return the result of the PutObject operation
     */
    public Single<PutObjectResponse> putObjectAsBytes(String fullKey, byte[] bytes) {
        PutObjectRequest.Builder builderRequest = PutObjectRequest.builder()
                .serverSideEncryption(ServerSideEncryption.AES256)
                .bucket(staticBucketName)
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
     * Reads a v1 message file from S3
     *
     * @param keyRelative the key
     * @param dataspace   the dataspace
     * @return Single of GetObjectResponse
     */
    public Single<ResponseBytes<GetObjectResponse>> readFromS3(String keyRelative, String dataspace) {
        // handle empty relativeKey
        if (isEmpty(keyRelative)) {
            return Single.error(new IllegalArgumentException("keyRelative cannot be empty"));
        }
        String fullKey = generateKeyV1(keyRelative, dataspace);
        GetObjectRequest.Builder builder = GetObjectRequest.builder()
                .bucket(dynamicBucketName)
                .key(fullKey);

        CompletableFuture<ResponseBytes<GetObjectResponse>> completableFuture =
                s3AsyncClient.getObject(builder.build(), AsyncResponseTransformer.toBytes());

        return ScheduledRxUtils.singleFromFuture(completableFuture);
    }

    /**
     * Reads a v2 message file from S3
     *
     * @param keyRelative           the key
     * @param ownerId               the ownerId of the message
     * @param processingStartedDate the UTC date when message processing started for this message.
     * @param dataspace             the dataspace
     * @return Single of GetObjectResponse
     */
    public Single<ResponseBytes<GetObjectResponse>> readFromS3(String keyRelative, String ownerId,
                                                               String processingStartedDate, String dataspace) {
        // handle empty relativeKey, ownerId, or processingStartedDate
        if (isEmpty(keyRelative)) {
            return Single.error(new IllegalArgumentException("keyRelative cannot be empty"));
        }
        if (isEmpty(ownerId)) {
            return Single.error(new IllegalArgumentException("ownerId cannot be empty"));
        }
        if (isEmpty(processingStartedDate)) {
            return Single.error(new IllegalArgumentException("processingStartedDate cannot be empty"));
        }
        String fullKey = generateKeyV2(keyRelative, ownerId, processingStartedDate, dataspace);
        GetObjectRequest.Builder builder = GetObjectRequest.builder()
                .bucket(staticBucketName)
                .key(fullKey);

        CompletableFuture<ResponseBytes<GetObjectResponse>> completableFuture =
                s3AsyncClient.getObject(builder.build(), AsyncResponseTransformer.toBytes());

        return ScheduledRxUtils.singleFromFuture(completableFuture);
    }

    /**
     * Reads a v2 message file from S3
     *
     * @param fullS3Key full s3 key of object to read from s3
     * @return Single of GetObjectResponse
     */
    public Single<ResponseBytes<GetObjectResponse>> readFromS3(String fullS3Key) {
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
}
