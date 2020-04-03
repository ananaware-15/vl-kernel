package com.tracelink.dnp.sdk.context.worldview.rx;


import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import com.tracelink.dnp.sdk.awsclient.TLAwsRegistry;
import com.tracelink.dnp.sdk.models.s3.DynamicS3;
import com.tracelink.dnp.sdk.models.s3.EphemeralS3;
import com.tracelink.dnp.sdk.models.s3.S3BucketConfiguration;
import com.tracelink.dnp.sdk.models.s3.S3BucketType;
import com.tracelink.dnp.sdk.models.s3.S3Configuration;
import com.tracelink.dnp.sdk.models.s3.StaticS3;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Maybe;
import io.reactivex.Single;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.core.BytesWrapper;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;

import java.io.ByteArrayInputStream;
import java.io.InputStream;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.context.ModuleContext.getModuleContext;
import static org.apache.commons.lang3.StringUtils.isEmpty;
import static org.apache.commons.lang3.StringUtils.join;

@SuppressWarnings({"unused", "WeakerAccess"})
public class S3ClientRxImpl implements S3ClientRx {

    private ContextLogger contextLogger;
    private Map<String, S3BucketConfiguration> bucketMap;
    private Map<Class<? extends S3BucketType>, List<String>> s3TypeToBucketMap;
    private String defaultBucketName;
    private S3Configuration s3Configuration;
    private S3Client s3Client;
    private S3AsyncClient s3AsyncClient;

    // Potentially local vars
    private Boolean failOnClassNotMapped;
    private String archiveBucket;
    private String archiveBucketName;
    private DefaultCredentialsProvider credentialsProvider;
    private ClientOverrideConfiguration clientConfiguration;
    private Region region;
    private static String DELIMITER = "/";


    private static List<Class<? extends S3BucketType>> s3BucketTypeClasses =
            Lists.newArrayList(DynamicS3.class, StaticS3.class, EphemeralS3.class);

    public Map<Class<? extends S3BucketType>, List<String>> getS3TypeToBucketMap() {
        return s3TypeToBucketMap;
    }

    public Map<String, S3BucketConfiguration> getBucketMap() {
        return bucketMap;
    }

    private String getBucketOrDefault(String bucketName) {
        return isEmpty(bucketName) ? defaultBucketName : bucketName;
    }

    public String getDefaultBucketName() {
        return defaultBucketName;
    }

    /**
     * Overloaded method that wraps its "sibling", by converting the Enum to the BucketType classes.
     * @param s3TypeEnum :
     * @return bucket name
     */
    public String getBucketByType(S3TypeEnum s3TypeEnum) {
        switch (s3TypeEnum) {
            case EPHEMERAL:
                return getBucketByType(EphemeralS3.class);
            case STATIC:
                return getBucketByType(StaticS3.class);

            case DYNAMIC:
            default:
                // For now we'll return the Dynamic type for default.
                return getBucketByType(DynamicS3.class);
        }
    }

    /**
     * Get the bucket for the given type.
     *
     * @param bucketType - Bucket type
     * @return Bucket name on success; empty string otherwise
     */
    public String getBucketByType(Class<? extends S3BucketType> bucketType) {
        return this.getS3TypeToBucketMap()
                .getOrDefault(bucketType, Lists.newArrayList())
                .stream()
                .map(bucketName -> getBucketMap().getOrDefault(bucketName, null))
                .filter(Objects::nonNull)
                .map(S3BucketConfiguration::getBucket)
                .findFirst()
                .orElse("");
    }

    /**
     * Generates Full S3 Path/Key
     * @param s3TypeEnum Bucket Compartment Type
     * @param keyRelative Suffix
     * @return String representation of S3 key path
     */
    public String generateKey(S3TypeEnum s3TypeEnum, String keyRelative) {

        return String.join(DELIMITER,
                s3TypeEnum.toString().toLowerCase(),
// TODO fix this
//                TLAwsRegistry.getClient(contextLogger).get().getDataspace(),
                getModuleContext().get().getAppName(),
                keyRelative
        );
    }



    /**
     * S3 Client.
     *
     * @param credentialsProvider - AWS credentials
     * @param clientConfiguration - Client configuration
     * @param region - Region which S3 operates
     * @param s3Configuration - S3 bucket configurations
     * @param contextLogger - ContextLogger object (Shared)
     */
    public S3ClientRxImpl(DefaultCredentialsProvider credentialsProvider,
                          ClientOverrideConfiguration clientConfiguration,
                          Region region, S3Configuration s3Configuration, ContextLogger contextLogger) {
        this.credentialsProvider = credentialsProvider;
        this.clientConfiguration = clientConfiguration;
        this.region = region;
        this.s3Configuration = s3Configuration;
        this.contextLogger = contextLogger;


        this.s3Client = S3Client.builder()
                .credentialsProvider(credentialsProvider)
                .overrideConfiguration(clientConfiguration)
                .region(region)
                .build();

        this.s3AsyncClient = S3AsyncClient.builder()
                .credentialsProvider(credentialsProvider)
                .overrideConfiguration(clientConfiguration)
                .region(region)
                .build();

        Try.run(this::initialize)
                .onFailure(e -> contextLogger.error("Failed to initialize s3 instance", e))
                .orElseThrow(e -> new RuntimeException("Failed to initialize S3", e));
    }

    /**
     * Internal implementation to check if object exists.
     *
     * NOTE: this should be used for all internal calls, so we aren't double dipping to get bucket or build key
     *
     * @param bucket S3 bucketName
     * @param fullKey prefix + keyRelative
     * @return Boolean
     */
    private Boolean doesObjectExist(String bucket, String fullKey) {
        if (!isEmpty(fullKey)) {
            HeadObjectRequest request = HeadObjectRequest.builder()
                    .bucket(bucket)
                    .key(fullKey)
                    .build();

            try {
                HeadObjectResponse response = s3Client.headObject(request);
                return true;
            } catch (NoSuchKeyException e) {
                return false;
            }
        }
        return false;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<Boolean> doesObjectExist(S3TypeEnum s3TypeEnum, String keyRelative) {
        if (!isEmpty(keyRelative)) {
            return Maybe.just(doesObjectExist(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative)));
        }
        return Maybe.just(false);
    }

    /**
     * internal implementation CREATE  (Should be used for internal calls)
     * @param bucket S3 bucket
     * @param fullKey prefix + keyRelative
     * @param inputStream payload
     * @return {@code Maybe<PutObjectResponse>} Maybe.empty() means object doesn't exist
     */
    private Maybe<PutObjectResponse> putObject(
            String bucket, String fullKey, InputStream inputStream, String contentEncoding) {

        Try<Long> available = Try.of(inputStream::available)
                .map(Integer::toUnsignedLong);

        if (available.isFailure()) {
            return Maybe.empty();
        }
        Long contentLength = available.get();

        // Get SSE
        ServerSideEncryption sse;
        if (bucketMap.get(bucket).getServerSideEncryption()) {
            sse = ServerSideEncryption.AES256;
        } else {
            sse = null;
        }

        Maybe<PutObjectResponse> result = Maybe.empty();
        if (!isEmpty(fullKey)) {
            Boolean objectExists = doesObjectExist(bucket, fullKey);
            if (!objectExists) {
                PutObjectRequest request = PutObjectRequest.builder()
                        .bucket(bucket)
                        .key(fullKey)
                        .contentLength(contentLength)
                        .serverSideEncryption(sse)
                        .contentEncoding(contentEncoding)
                        .build();

                RequestBody body = RequestBody.fromInputStream(inputStream, contentLength);

                result = Maybe.just(Try.ofNullable(s3Client.putObject(request,body)).get());
            }
        }
        return result;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<PutObjectResponse> putObject(S3TypeEnum s3TypeEnum, String keyRelative, InputStream inputStream) {
        return putObject(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative), inputStream,
                 "application/octet-stream");
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<PutObjectResponse> putString(S3TypeEnum s3TypeEnum, String keyRelative, String input) {

        Maybe<PutObjectResponse> retVal = Maybe.empty();

        if (!StringUtils.isEmpty(input)) {
            InputStream inputStream = new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8));
            Long length = Integer.toUnsignedLong(input.getBytes(StandardCharsets.UTF_8).length);

            retVal = putObject(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative), inputStream,
                    null);
        }
        return retVal;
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

            retVal = Maybe.just(Try.ofNullable(s3Client.getObject(request, ResponseTransformer.toBytes())).get());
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

        Maybe<String> retVal = Maybe.empty();
        Boolean exists = doesObjectExist(bucket, fullKey);
        if (exists) {
            retVal = Try.ofNullable(getObject(bucket, fullKey)
                .map(BytesWrapper::asInputStream)
                .map(is -> IOUtils.toString(is, Charset.defaultCharset()))).get();
        }
        return retVal;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<InputStream> getInputStream(S3TypeEnum s3TypeEnum, String keyRelative) {
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);

        Maybe<InputStream> retVal = Maybe.empty();
        Boolean exists = doesObjectExist(bucket, fullKey);
        if (exists) {
            retVal = getObject(bucket, fullKey).map(BytesWrapper::asInputStream);
        }
        return retVal;
    }

    /**
     * {@inheritDoc}
     */
    private Maybe<PutObjectResponse> updateObject(
            String bucket, String fullKey, InputStream inputStream, String contentEncoding) {

        Maybe<PutObjectResponse> result = Maybe.empty();
        if (!isEmpty(fullKey)) {
            Boolean objectExists = doesObjectExist(bucket, fullKey);
            if (objectExists) {
                result = putObject(bucket, fullKey, inputStream, contentEncoding);
            }
        }
        return result;
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<PutObjectResponse> updateObject(
            S3TypeEnum s3TypeEnum, String keyRelative, InputStream inputStream) {
        return updateObject(getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative), inputStream,
                "application/octet-stream");
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<PutObjectResponse> updateString(S3TypeEnum s3TypeEnum, String keyRelative, String input) {

        Maybe<PutObjectResponse> retVal = Maybe.empty();
        if (input != null) {
            InputStream inputStream = new ByteArrayInputStream(input.getBytes(StandardCharsets.UTF_8));
            retVal = updateObject(
                    getBucketByType(s3TypeEnum), generateKey(s3TypeEnum, keyRelative), inputStream, null);
        }
        return retVal;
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

            retVal = Maybe.just(Try.ofNullable(s3Client.listObjectsV2(request)).get());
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

            retVal = Maybe.just(Try.ofNullable(s3Client.listObjectsV2(request)).get());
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
    public Maybe<Boolean> delObject(S3TypeEnum s3TypeEnum, String keyRelative) {
        String bucket = getBucketByType(s3TypeEnum);
        String fullKey = generateKey(s3TypeEnum, keyRelative);
        Maybe<Boolean> retVal = Maybe.just(false);
        if (!isEmpty(keyRelative)) {
            Boolean objectExist = doesObjectExist(bucket, fullKey);
            if (objectExist) {
                DeleteObjectRequest request = DeleteObjectRequest.builder()
                        .bucket(bucket)
                        .key(fullKey)
                        .build();
                retVal = Maybe.just(Try.run(() -> s3Client.deleteObject(request)).isSuccess());
            }
        }
        return retVal;
    }

    @SuppressWarnings("Duplicates")
    private void initialize() throws Exception {

        Try.run(() -> parseBuckets(s3Configuration))
                .orElseThrow(throwable -> new Exception("Could not parse buckets for S3 client.", throwable));

        bucketMap.forEach((key, value) -> contextLogger.info("Bucket: " + key + " => " + value));

        s3TypeToBucketMap.forEach((key, value) ->
                contextLogger.info("Category: " + key.getSimpleName() + ", Bucket: " + join(value, ",")));

        archiveBucket = bucketMap.values().stream()
                .filter(S3BucketConfiguration::getArchiveBucket)
                .map(S3BucketConfiguration::getBucketType)
                .findAny()
                .orElse(null);

        if (!isEmpty(archiveBucket)) {
            contextLogger.info("Archiving is configured to use bucket " + archiveBucket);
        } else {
            contextLogger.info("S3 archiving is not configured");
        }

        for (Class<? extends S3BucketType> c : s3BucketTypeClasses) {
            if (!s3TypeToBucketMap.containsKey(c)) {
                throw new Exception("S3CategoryToBucketMap must define a mapping for " + c);
            }
        }

        for (String bucketName : s3TypeToBucketMap.values().stream()
                .flatMap(List::stream)
                .collect(Collectors.toList())) {
            if (!bucketMap.containsKey(bucketName)) {
                throw new Exception("Unknown bucket: " + bucketName);
            }
        }

        defaultBucketName = bucketMap.values().stream()
                .filter(S3BucketConfiguration::getDefaultBucket)
                .findAny()
                .map(S3BucketConfiguration::getBucket).orElse("");

        archiveBucketName = bucketMap.values().stream()
                .filter(S3BucketConfiguration::getArchiveBucket)
                .findAny()
                .map(S3BucketConfiguration::getBucket)
                .orElse(null);

        List<String> bucketNameStrings = bucketMap.values().stream()
                .map(s3BucketConfiguration ->
                        s3BucketConfiguration.getBucketType() + ":" + s3BucketConfiguration.getBucket())
                .collect(Collectors.toList());

        contextLogger.info("Buckets:[" + join(bucketNameStrings, ", ") + "]");
        contextLogger.info("Archive Bucket: " + Maybe.just(Try.ofNullable(archiveBucketName).orElse("--")));

    }

    @SuppressWarnings("Duplicates")
    private void parseBuckets(S3Configuration s3Configuration) throws Exception {
        int numberOfDefaultBuckets = (int) s3Configuration.getConfiguredBuckets().stream()
                .filter(S3BucketConfiguration::getDefaultBucket).count();

        if (numberOfDefaultBuckets == 0) {
            throw new Exception("One default s3 bucket must be configured");
        } else if (numberOfDefaultBuckets > 1) {
            throw new Exception("Only one default s3 bucket must be configured");
        }

        int numberOfArchiveBuckets = (int) s3Configuration.getConfiguredBuckets().stream()
                .filter(S3BucketConfiguration::getArchiveBucket).count();

        if (numberOfArchiveBuckets == 0) {
            throw new Exception("One archive s3 bucket must be configured");
        } else if (numberOfArchiveBuckets > 1) {
            throw new Exception("Only one archive s3 bucket must be configured");
        }

        if (s3Configuration.getConfiguredBuckets().stream()
                .map(S3BucketConfiguration::getBucket).anyMatch(StringUtils::isEmpty)) {
            throw new Exception("Bucket cannot be null");
        }

        bucketMap = s3Configuration.getConfiguredBuckets().stream()
                .collect(Collectors.toMap(S3BucketConfiguration::getBucketType, Function.identity()));
        s3TypeToBucketMap =  getBucketNamesForS3TypeMap();
        failOnClassNotMapped = s3Configuration.getFailOnClassNotMapped();
    }

    private Map<Class<? extends S3BucketType>, List<String>>  getBucketNamesForS3TypeMap() {
        if (!s3Configuration.getS3Type2BucketMap().isEmpty()) {
            return s3Configuration.getS3Type2BucketMap();
        } else {
            //    val mapping = s3Category2BucketMappings.map(m => {
            //      val clazz: Class[_ <: IS3Category] =
            //      S3.s3CategoryClasses.find(_.getSimpleName == m.s3Category).getOrElse(
            //        throw new InternalException(s"s3Category class not found ${m.s3Category}"))
            //      (clazz, m.bucketList.toList)
            //    }).toMap

            // TODO: Would like to convert to remove the mutable hashmap, but need to figure out
            //  how to get hte above to compile
            Map<Class<? extends S3BucketType>, List<String>> mapping = Maps.newHashMap();

            s3Configuration.getS3Type2BucketMappings().forEach(m -> {

                Try<Class<? extends S3BucketType>> clazzTry = Try.of(() -> S3ClientRxImpl.s3BucketTypeClasses.stream()
                        .filter(is3Category -> (Objects.equals(Optional.ofNullable(is3Category)
                                .map(Class::getSimpleName)
                                .orElse(""), m.getS3Type())))
                        .findFirst().orElseThrow(() -> new Exception("s3Type class not found "
                                + m.getS3Type())));

                clazzTry.onSuccess(clazz -> mapping.put(clazz, m.getBucketList()));
            });

            s3Configuration.setS3Type2BucketMap(mapping);
            return mapping;
        }
    }

    private void gorBuilder(String bucketName, String key, GetObjectRequest.Builder gor) {
        gor.key(key).bucket(bucketName);
    }

    private void porBuilder(String bucketName, String key, PutObjectRequest.Builder por) {
        por.key(key).bucket(bucketName);
    }

    private InternalServerErrorException throwInternalServerError(Throwable throwable) {
        return new InternalServerErrorException("IntervalServerError [500]", throwable);
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Single<PutObjectResponse> putObjectBytes(S3TypeEnum s3TypeEnum, String keyRelative, byte[] bytes)
            throws InternalServerErrorException {
        return Single.just(Try.of(
                () -> Maybe.fromFuture(s3AsyncClient.putObject(
                        builder -> porBuilder(
                                getBucketByType(s3TypeEnum),
                                generateKey(s3TypeEnum, keyRelative),
                                builder),
                        AsyncRequestBody.fromBytes(bytes))
                        .toCompletableFuture())
                        .blockingGet())
                .orElseThrow(this::throwInternalServerError));
    }

    /**
     * {@inheritDoc}
     */
    @Override
    public Maybe<byte[]> getObjectBytes(S3TypeEnum s3TypeEnum, String keyRelative) throws InternalServerErrorException {
        return Maybe.just(Try.of(
                () -> Maybe.fromFuture(s3AsyncClient.getObject(
                        builder -> gorBuilder(
                                getBucketByType(s3TypeEnum),
                                generateKey(s3TypeEnum, keyRelative),
                                builder),
                        AsyncResponseTransformer.toBytes())
                        .toCompletableFuture())
                        .blockingGet())
                .orElseThrow(this::throwInternalServerError)
                .asByteArray());
    }

}
