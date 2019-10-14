package com.tracelink.dnp.sdk.awsclient;

import com.google.common.collect.Lists;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.exceptions.HandlerErrorCode;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.sdk.awsclient.models.DynamicS3;
import com.tracelink.dnp.sdk.awsclient.models.EphemeralS3;
import com.tracelink.dnp.sdk.awsclient.models.IS3Category;
import com.tracelink.dnp.sdk.awsclient.models.S3BucketConfiguration;
import com.tracelink.dnp.sdk.awsclient.models.S3Configuration;
import com.tracelink.dnp.api.context.S3Path;
import com.tracelink.dnp.sdk.awsclient.models.StaticS3;
import io.reactivex.Maybe;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.auth.credentials.ProfileCredentialsProvider;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.core.async.AsyncRequestBody;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.core.sync.ResponseTransformer;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.Bucket;
import software.amazon.awssdk.services.s3.model.CreateBucketRequest;
import software.amazon.awssdk.services.s3.model.CreateBucketResponse;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.ListBucketsResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.NoSuchKeyException;
import software.amazon.awssdk.services.s3.model.Permission;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.ServerSideEncryption;

import java.io.ByteArrayInputStream;
import java.io.File;
import java.io.InputStream;
import java.nio.charset.Charset;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.stream.Collectors;

import static org.apache.commons.lang3.StringUtils.isEmpty;
import static org.apache.commons.lang3.StringUtils.join;


@SuppressWarnings({"unused", "WeakerAccess"})
public class TLS3ClientImpl implements com.tracelink.dnp.api.context.S3Client {

    private Logger logger = LoggerFactory.getLogger(TLS3ClientImpl.class);
    private Map<String, S3BucketConfiguration> bucketMap;
    private Map<Class<? extends IS3Category>, List<String>> s3CategoryToBucketMap;
    private Boolean failOnClassNotMapped;
    private String archiveBucket;
    private String archiveBucketName;
    private String defaultBucketName;
    private S3Configuration s3Configuration;
    private DefaultCredentialsProvider credentialsProvider;
    private ClientOverrideConfiguration clientConfiguration;
    private Region region;
    private S3Client s3Client;
    private S3AsyncClient s3AsyncClient;

    private static List<Class<? extends IS3Category>> s3CategoryClasses =
            Lists.newArrayList(DynamicS3.class, StaticS3.class, EphemeralS3.class);


    private static String DELIMITER = "/";

    public Map<Class<? extends IS3Category>, List<String>> getS3CategoryToBucketMap() {
        return s3CategoryToBucketMap;
    }

    public Map<String, S3BucketConfiguration> getBucketMap() {
        return bucketMap;
    }

    private String getBucketOrDefault(String bucket) {
        return isEmpty(bucket) ? defaultBucketName : bucket;
    }

    public String getDefaultBucketName() {
        return defaultBucketName;
    }

    /**
     * Get the bucket for the given category.
     *
     * @param category - Bucket category
     * @return Bucket name on success; empty string otherwise
     */
    public String getBucketByCategory(Class<? extends IS3Category> category) {
        return this.getS3CategoryToBucketMap()
                .getOrDefault(category, Lists.newArrayList())
                .stream()
                .map(bucketName -> getBucketMap().getOrDefault(bucketName, null))
                .filter(Objects::nonNull)
                .map(S3BucketConfiguration::getBucket)
                .findFirst()
                .orElse("");
    }

    /**
     * S3 Client.
     *
     * @param credentialsProvider - AWS credentials
     * @param clientConfiguration - Client configuration
     * @param region - Region which S3 operates
     * @param s3Configuration - S3 bucket configurations
     */
    public TLS3ClientImpl(DefaultCredentialsProvider credentialsProvider,
                          ClientOverrideConfiguration clientConfiguration,
                          Region region, S3Configuration s3Configuration) {
        this.credentialsProvider = credentialsProvider;
        this.clientConfiguration = clientConfiguration;
        this.region = region;
        this.s3Configuration = s3Configuration;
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
                .onFailure(e -> logger.error("Failed to initialize s3 instance", e))
                .orElseThrow(e -> new RuntimeException("Failed to initialize S3", e));
    }

    @Override
    public Boolean doesObjectExistByPathAndId(String path, String id) {
        return doesObjectExist(genKey(path, id).orElse(""), null);
    }

    @Override
    public Boolean doesObjectExistByPathAndId(String path, String id, String bucket) {
        return doesObjectExist(genKey(path, id).orElse(""), bucket);
    }

    @Override
    public Boolean doesObjectExistByPathAndId(S3Path s3Path) {
        return doesObjectExistByPathAndId(s3Path.getPath(), s3Path.getId(), s3Path.getBucket());
    }

    @Override
    public Boolean doesObjectExist(String key, String bucket) {
        if (!isEmpty(key)) {
            GetObjectRequest request = GetObjectRequest.builder()
                    .bucket(getBucketOrDefault(bucket))
                    .key(key)
                    .build();

            try {
                GetObjectResponse response = s3Client.getObject(request).response();
                return true;
            } catch (NoSuchKeyException e) {
                return false;
            }
        }
        return false;
    }

    @Override
    public Optional<PutObjectResponse> putObjectByPathAndId(String path, String id, byte[] obj, String bucket) {
        return putObject(genKey(path, id).orElse(""), bucket, new ByteArrayInputStream(obj),
                Integer.toUnsignedLong(obj.length), ServerSideEncryption.AES256, null);
    }

    @Override
    public Optional<PutObjectResponse> putObjectByPathAndId(String path, String id, byte[] obj) {
        return putObjectByPathAndId(path, id, obj, defaultBucketName);
    }

    @Override
    public Optional<PutObjectResponse> putObjectByPathAndId(S3Path s3Path, byte[] obj) {
        return putObjectByPathAndId(s3Path.getPath(), s3Path.getId(), obj, s3Path.getBucket());
    }

    @Override
    public Optional<PutObjectResponse> putEnvironmentObject(String path, String id, byte[] obj, String bucket) {
        return putObjectByPathAndId(buildEnvironmentPath(path), id, obj, bucket);
    }

    @Override
    public Optional<PutObjectResponse> putEnvironmentObject(String path, String id, byte[] obj) {
        return putEnvironmentObject(path, id, obj, defaultBucketName);
    }

    @Override
    public Optional<PutObjectResponse> putEnvironmentObject(S3Path s3Path, byte[] obj) {
        return putEnvironmentObject(s3Path.getPath(), s3Path.getId(), obj, s3Path.getBucket());
    }

    @Override
    public Optional<PutObjectResponse> putServiceObject(String path, String id, byte[] obj, String bucket) {
        return putObjectByPathAndId(buildServicePath(path), id, obj, bucket);
    }

    @Override
    public Optional<PutObjectResponse> putServiceObject(String path, String id, byte[] obj) {
        return putServiceObject(path, id, obj, defaultBucketName);
    }

    @Override
    public Optional<PutObjectResponse> putServiceObject(S3Path s3Path, byte[] obj) {
        return putServiceObject(s3Path.getPath(), s3Path.getId(), obj, s3Path.getBucket());
    }

    @Override
    public Optional<PutObjectResponse> putObject(String key, String bucket, InputStream input,
                                                 Boolean requestServerSideEncryption) {
        Map<String, String> metadata = Maps.newHashMap();

        Try<Long> available = Try.of(input::available)
                .map(Integer::toUnsignedLong);

        if (available.isFailure()) {
            return Optional.empty();
        }

        ServerSideEncryption sse;
        if (requestServerSideEncryption) {
            sse = ServerSideEncryption.AES256;
        } else {
            sse = null;
        }

        return putObject(key, bucket, input, available.get(), sse, "application/octet-stream");
    }

    @Override
    public void putObject(String bucketName, String key, byte[] bytes) throws HttpCodedException {
        Try.of(
                () -> Maybe.fromFuture(s3AsyncClient.putObject(
                        builder -> porBuilder(bucketName, key, builder),
                        AsyncRequestBody.fromBytes(bytes))
                        .toCompletableFuture())
                        .blockingGet())
                .orElseThrow(this::mapException);
    }

    @Override
    public Optional<PutObjectResponse> putObject(String key, String bucket, InputStream input,
                                                 Long contentLength, ServerSideEncryption sse,
                                                 String contentEncoding) {
        Optional<PutObjectResponse> result = Optional.empty();
        if (!isEmpty(key)) {
            Boolean objectExists = doesObjectExist(key, bucket);
            if (!objectExists) {
                PutObjectRequest request = PutObjectRequest.builder()
                        .bucket(getBucketOrDefault(bucket))
                        .key(key)
                        .contentLength(contentLength)
                        .serverSideEncryption(sse)
                        .contentEncoding(contentEncoding)
                        .build();

                RequestBody body = RequestBody.fromInputStream(input, contentLength);
                
                result = Optional.ofNullable(s3Client.putObject(request, body));
            }
        }
        return result;
    }

    @Override
    public Optional<PutObjectResponse> putStringByPathAndId(String path, String id, String bucket, String input) {
        return putString(genKey(path, id).orElse(""), bucket, input);
    }

    @Override
    public Optional<PutObjectResponse> putStringByPathAndId(String path, String id, String input) {
        return putString(genKey(path, id).orElse(""), null, input);
    }

    @Override
    public Optional<PutObjectResponse> putStringByPathAndId(S3Path s3Path, String input) {
        return putStringByPathAndId(s3Path.getPath(), s3Path.getId(), s3Path.getBucket(), input);
    }

    @Override
    public Optional<PutObjectResponse> putEnvironmentString(String path, String id, String bucket, String input) {
        return putStringByPathAndId(buildEnvironmentPath(path), id, bucket, input);
    }

    @Override
    public Optional<PutObjectResponse> putEnvironmentString(String path, String id, String input) {
        return putEnvironmentString(path, id, defaultBucketName, input);
    }

    @Override
    public Optional<PutObjectResponse> putEnvironmentString(S3Path s3Path, String input) {
        return putEnvironmentString(s3Path.getPath(), s3Path.getId(), s3Path.getBucket(), input);
    }

    @Override
    public Optional<PutObjectResponse> putServiceString(String path, String id, String bucket, String input) {
        return putStringByPathAndId(buildServicePath(path), id, bucket, input);
    }

    @Override
    public Optional<PutObjectResponse> putServiceString(String path, String id, String input) {
        return putServiceString(path, id, null, input);
    }

    @Override
    public Optional<PutObjectResponse> putServiceString(S3Path s3Path, String input) {
        return putServiceString(s3Path.getPath(), s3Path.getId(), s3Path.getBucket(), input);
    }

    @Override
    public Optional<PutObjectResponse> putString(String key, String bucket, String input) {
        Optional<PutObjectResponse> retVal = Optional.empty();
        if (!StringUtils.isEmpty(input)) {
            InputStream inputStream = new ByteArrayInputStream(input.getBytes(Charset.forName("UTF-8")));
            Long length = Integer.toUnsignedLong(input.getBytes(Charset.forName("UTF-8")).length);

            retVal = putObject(key, bucket, inputStream, length, ServerSideEncryption.AES256, null);
        }
        return retVal;
    }

    @Override
    public Optional<PutObjectResponse> putString(String key, String input) {
        return putString(key, null, input);
    }

    @Override
    public Optional<ResponseBytes> getObjectOpt(String key, String bucket) {
        Optional<ResponseBytes> retVal = Optional.empty();
        if (!isEmpty(key)) {
            GetObjectRequest request = GetObjectRequest.builder()
                    .bucket(getBucketOrDefault(bucket))
                    .key(key)
                    .build();

            retVal = Optional.ofNullable(s3Client.getObject(request, ResponseTransformer.toBytes()));
        }
        return retVal;
    }

    @Override
    public Optional<ResponseBytes> getObject(String key) {
        return getObjectOpt(key, null);
    }

    @Override
    public byte[] getObject(String bucketName, String key) throws HttpCodedException {
        return Try.of(
                () -> Maybe.fromFuture(s3AsyncClient.getObject(
                        builder -> gorBuilder(bucketName, key, builder),
                        AsyncResponseTransformer.toBytes())
                        .toCompletableFuture())
                        .blockingGet())
                .orElseThrow(this::mapException)
                .asByteArray();
    }

    @Override
    public Optional<ResponseBytes> getObjectByPathAndId(String path, String id, String bucket) {
        return getObjectOpt(genKey(path, id).orElse(""), bucket);
    }

    @Override
    public Optional<ResponseBytes> getObjectByPathAndId(String path, String id) {
        return getObjectOpt(genKey(path, id).orElse(""), null);
    }

    @Override
    public Optional<ResponseBytes> getObjectByPathAndId(S3Path s3Path) {
        return getObjectByPathAndId(s3Path.getPath(), s3Path.getId(), s3Path.getBucket());
    }

    @Override
    public Optional<ResponseBytes> getEnvironmentObject(String path, String id, String bucket) {
        return getObjectByPathAndId(buildEnvironmentPath(path), id, bucket);
    }

    @Override
    public Optional<ResponseBytes> getEnvironmentObject(String path, String id) {
        return getEnvironmentObject(path, id, null);
    }

    @Override
    public Optional<ResponseBytes> getEnvironmentObject(S3Path s3Path) {
        return getEnvironmentObject(s3Path.getPath(), s3Path.getId(), s3Path.getBucket());
    }

    @Override
    public Optional<ResponseBytes> getServiceObject(String path, String id, String bucket) {
        return getObjectByPathAndId(buildServicePath(path), id, bucket);
    }

    @Override
    public Optional<ResponseBytes> getServiceObject(String path, String id) {
        return getServiceObject(path, id, null);
    }

    @Override
    public Optional<ResponseBytes> getServiceObject(S3Path s3Path) {
        return getServiceObject(s3Path.getPath(), s3Path.getId(), s3Path.getBucket());
    }

    @Override
    public Optional<String> getString(String key, String bucket) {
        Optional<String> retVal = Optional.empty();
        Boolean exists = doesObjectExist(key, bucket);
        if (exists) {
            retVal = Try.fromOptional(getObjectOpt(key, bucket))
                    .map(res -> res.asInputStream())
                    .mapTry(is -> IOUtils.toString(is, Charset.defaultCharset()))
                    .map(Optional::ofNullable)
                    .orElse(Optional.empty());
        }
        return retVal;
    }

    @Override
    public Optional<String> getString(String key)  {
        return getString(key, null);
    }

    @Override
    public Optional<String> getStringByPathAndId(String path, String id, String bucket) {
        return getString(genKey(path, id).orElse(""), bucket);
    }

    @Override
    public Optional<String> getStringByPathAndId(String path, String id)  {
        return getString(genKey(path, id).orElse(""), null);
    }

    @Override
    public Optional<String> getStringByPathAndId(S3Path s3Path) {
        return getStringByPathAndId(s3Path.getPath(), s3Path.getId(), s3Path.getBucket());
    }

    @Override
    public Optional<String> getEnvironmentString(String path, String id, String bucket) {
        if (StringUtils.isEmpty(s3Configuration.getEnvironment())) {
            throw new IllegalArgumentException("S3 Environment not configured");
        }

        String fullPath = buildPath(s3Configuration.getEnvironment(), path);
        return getStringByPathAndId(fullPath, id, bucket);
    }

    @Override
    public Optional<String> getEnvironmentString(String path, String id) {
        return getEnvironmentString(path, id, null);
    }

    @Override
    public Optional<String> getEnvironmentString(S3Path s3Path) {
        return getEnvironmentString(s3Path.getPath(), s3Path.getId(), s3Path.getBucket());
    }

    @Override
    public Optional<String> getServiceString(String path, String id, String bucket) {
        return getStringByPathAndId(buildServicePath(path), id, bucket);
    }

    @Override
    public Optional<String> getServiceString(String path, String id) {
        return getServiceString(path, id, null);
    }

    @Override
    public Optional<String> getServiceString(S3Path s3Path) {
        return getServiceString(s3Path.getPath(), s3Path.getId(), s3Path.getBucket());
    }

    @Override
    public Optional<InputStream> getInputStream(String key, String bucket) {
        Optional<InputStream> retVal = Optional.empty();
        Boolean exists = doesObjectExist(key, bucket);
        if (exists) {
            retVal = getObjectOpt(key, bucket).map(obj -> obj.asInputStream());
        }
        return retVal;
    }

    @Override
    public Optional<InputStream> getInputStream(String key) {
        return getInputStream(key, null);
    }

    @Override
    public Optional<InputStream> getInputStreamByPathAndId(String path, String id, String bucket) {
        return getInputStream(genKey(path, id).orElse(""), bucket);
    }

    @Override
    public Optional<InputStream> getInputStreamByPathAndId(String path, String id) {
        return getInputStream(genKey(path, id).orElse(""), null);
    }

    @Override
    public Optional<PutObjectResponse> updateObjectByPathAndId(String path, String id, byte[] obj, String bucket) {
        InputStream inputStream = new ByteArrayInputStream(obj);
        return updateObject(genKey(path, id).orElse(""), bucket, inputStream,
                Integer.toUnsignedLong(obj.length), ServerSideEncryption.AES256, null);
    }

    @Override
    public Optional<PutObjectResponse> updateObjectByPathAndId(String path, String id, byte[] obj) {
        return putObjectByPathAndId(path, id, obj, null);
    }

    @Override
    public Optional<PutObjectResponse> updateObject(String key, String bucket,
                                                    InputStream input, Boolean requestServerSideEncryption) {
        Try<Long> available = Try.of(input::available)
                .map(Integer::toUnsignedLong);

        if (available.isFailure()) {
            return Optional.empty();
        }

        String contentType = "application/octet-stream";
        ServerSideEncryption sse = null;
        if (requestServerSideEncryption) {
            sse = ServerSideEncryption.AES256;
        }

        return updateObject(key, bucket, input, available.get(), sse, contentType);
    }

    @Override
    public Optional<PutObjectResponse> updateObject(String key, String bucket, InputStream input,
                                                    Long contentLength, ServerSideEncryption sse,
                                                    String contentType) {
        Optional<PutObjectResponse> result = Optional.empty();
        if (!isEmpty(key)) {
            Boolean objectExists = doesObjectExist(key, bucket);
            if (objectExists) {
                result = putObject(key, bucket, input, contentLength, sse, contentType);
            }
        }
        return result;
    }

    @Override
    public Optional<PutObjectResponse> updateString(String key, String bucket, String input) {
        Optional<PutObjectResponse> retVal = Optional.empty();
        if (input != null) {
            InputStream inputStream = new ByteArrayInputStream(input.getBytes(Charset.forName("UTF-8")));
            Long contentLength = Integer.toUnsignedLong(input.getBytes(Charset.forName("UTF-8")).length);
            retVal = updateObject(key, bucket, inputStream, contentLength, ServerSideEncryption.AES256, null);
        }
        return retVal;
    }

    @Override
    public Optional<PutObjectResponse> updateStringByPathAndId(String path, String id, String bucket, String input) {
        return updateString(genKey(path, id).orElse(""), bucket, input);
    }

    @Override
    public Optional<PutObjectResponse> updateStringByPathAndId(String path, String id, String input) {
        return updateString(genKey(path, id).orElse(""), null, input);
    }

    @Override
    public Optional<PutObjectResponse> updateStringByPathAndId(S3Path s3Path, String input) {
        return updateStringByPathAndId(s3Path.getPath(), s3Path.getId(), s3Path.getBucket(), input);
    }

    @Override
    public Optional<ListObjectsV2Response> listObjects(String path, String bucket) {
        Optional<ListObjectsV2Response> retVal = Optional.empty();
        if (!isEmpty(path)) {
            ListObjectsV2Request request = ListObjectsV2Request.builder()
                    .bucket(getBucketOrDefault(bucket))
                    .prefix(path)
                    .delimiter(null)
                    .maxKeys(1000)
                    .build();

            retVal = Optional.ofNullable(s3Client.listObjectsV2(request));
        }
        return retVal;
    }

    @Override
    public Optional<ListObjectsV2Response> listObjects(String path) {
        return listObjects(path, null);
    }

    @Override
    public Optional<ListObjectsV2Response> listNextBatchOfObjects(String path, String bucket,
                                                                  ListObjectsV2Response objectListing) {
        Optional<ListObjectsV2Response> retVal = Optional.empty();
        if (objectListing != null) {
            ListObjectsV2Request request = ListObjectsV2Request.builder()
                    .bucket(getBucketOrDefault(bucket))
                    .prefix(path)
                    .continuationToken(objectListing.nextContinuationToken())
                    .delimiter(null)
                    .maxKeys(1000)
                    .build();

            retVal = Optional.ofNullable(s3Client.listObjectsV2(request));
        }

        return retVal;
    }

    @Override
    public Boolean delObjectByPathAndId(String path, String id, String bucket) {
        return delObject(genKey(path, id).orElse(""), bucket);
    }

    @Override
    public Boolean delObjectByPathAndId(String path, String id) {
        return delObject(genKey(path, id).orElse(""), null);
    }

    @Override
    public Boolean delObjectByPathAndId(S3Path s3Path) {
        return delObjectByPathAndId(s3Path.getPath(), s3Path.getId(), s3Path.getBucket());
    }

    @Override
    public Boolean delObject(String key) {
        return delObject(key, null);
    }

    @Override
    public Boolean delObject(String key, String bucket) {
        Boolean retVal = false;
        if (!isEmpty(key)) {
            Boolean objectExist = doesObjectExist(key, bucket);
            if (objectExist) {
                DeleteObjectRequest request = DeleteObjectRequest.builder()
                        .bucket(getBucketOrDefault(bucket))
                        .key(key)
                        .build();
                retVal = Try.run(() -> s3Client.deleteObject(request)).isSuccess();
            }
        }
        return retVal;
    }

    private static final String MOVED_DIRECTORY_NAME = "moved-multis3"; // choose a name not likely to occur in nature

    private String calcProcessedId(String id, String processedIndicate) {
        File file = new File(id);
        String root = Optional.ofNullable(file.getParent()).map(p -> p + "/").orElse("");
        String newPath = root + processedIndicate + "/" + file.getName();
        if (newPath.startsWith("//")) {
            return newPath.substring(1, newPath.length());
        } else {
            return newPath;
        }
    }

    private void initialize() throws Exception {

        Try.run(() -> parseBuckets(s3Configuration))
                .orElseThrow(e -> new Exception("Could not parse buckets for S3 client.", e));

        bucketMap.forEach((key, value) -> logger.info("Bucket: " + key + " => " + value));

        s3CategoryToBucketMap.forEach((key, value) ->
                logger.info("Category: " + key.getSimpleName() + ", Bucket: " + join(value, ",")));

        archiveBucket = bucketMap.values().stream()
                .filter(S3BucketConfiguration::getArchiveBucket)
                .map(S3BucketConfiguration::getBucketName)
                .findAny()
                .orElse(null);

        if (!isEmpty(archiveBucket)) {
            logger.info("Archiving is configured to use bucket " + archiveBucket);
        } else {
            logger.info("S3 archiving is not configured");
        }

        for (Class<? extends IS3Category> c : s3CategoryClasses) {
            if (!s3CategoryToBucketMap.containsKey(c)) {
                throw new Exception("S3CategoryToBucketMap must define a mapping for " + c);
            }
        }

        for (String bucketName : s3CategoryToBucketMap.values().stream()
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
                .map(x -> x.getBucketName() + ":" + x.getBucket())
                .collect(Collectors.toList());

        logger.info("Buckets:[" + join(bucketNameStrings, ", ") + "]");
        logger.info("Archive Bucket: " + Optional.ofNullable(archiveBucketName).orElse("--"));

        ListBucketsResponse existingBuckets = s3Client.listBuckets();
        List<String> existingBucketNames = existingBuckets.buckets().stream()
                .map(Bucket::name)
                .collect(Collectors.toList());

        List<String> bucketCreationFailures = bucketMap.values().stream()
                .map(S3BucketConfiguration::getBucket)
                .filter(name -> !existingBucketNames.contains(name))
                .collect(Collectors.toList());

        bucketCreationFailures = bucketCreationFailures.stream()
                .map(this::createBucket)
                .filter(Optional::isPresent)
                .map(Optional::get)
                .collect(Collectors.toList());

        if (!bucketCreationFailures.isEmpty()) {
            throw new Exception(String.format("Failure creating buckets: [%s]",
                    join(bucketCreationFailures, ", ")));
        }
    }

    private Optional<String> createBucket(String name) {
        CreateBucketRequest request = CreateBucketRequest.builder()
                .bucket(name)
                .build();
        Try<CreateBucketResponse> bucketTry = Try.of(() -> s3Client.createBucket(request));
        if (bucketTry.isFailure() || bucketTry.get() == null) {
            logger.error(String.format("Could not create S3 bucket [%s]", name), bucketTry.getCause());
            return Optional.of(name);
        }
        return Optional.empty();
    }

    private void parseBuckets(S3Configuration s3Configuration) throws Exception {
        int numberOfDefaultBuckets = s3Configuration.getConfiguredBuckets().stream()
                .filter(S3BucketConfiguration::getDefaultBucket)
                .collect(Collectors.toList()).size();

        if (numberOfDefaultBuckets == 0) {
            throw new Exception("One default s3 bucket must be configured");
        } else if (numberOfDefaultBuckets > 1) {
            throw new Exception("Only one default s3 bucket must be configured");
        }

        int numberOfArchiveBuckets = s3Configuration.getConfiguredBuckets().stream()
                .filter(S3BucketConfiguration::getArchiveBucket)
                .collect(Collectors.toList()).size();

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
                .collect(Collectors.toMap(S3BucketConfiguration::getBucketName, Function.identity()));
        s3CategoryToBucketMap = getBucketNamesForS3CategoryMap();
        failOnClassNotMapped = s3Configuration.getFailOnClassNotMapped();
    }

    private Optional<String> genKey(String path, String id) {
        Optional<String> retVal = Optional.empty();
        if (!isEmpty(id)) {
            if (isEmpty(path)) {
                retVal = Optional.of(id);
            } else {
                retVal = Optional.of(path + DELIMITER + id);
            }
        }
        return retVal;
    }

    private Map<Class<? extends IS3Category>, List<String>> getBucketNamesForS3CategoryMap() {
        if (!s3Configuration.getS3Category2BucketMap().isEmpty()) {
            return s3Configuration.getS3Category2BucketMap();
        } else {
            //    val mapping = s3Category2BucketMappings.map(m => {
            //      val clazz: Class[_ <: IS3Category] =
            //      S3.s3CategoryClasses.find(_.getSimpleName == m.s3Category).getOrElse(
            //        throw new InternalException(s"s3Category class not found ${m.s3Category}"))
            //      (clazz, m.bucketList.toList)
            //    }).toMap

            // TODO: Would like to convert to remove the mutable hashmap, but need to figure out
            //  how to get hte above to compile
            Map<Class<? extends IS3Category>, List<String>> mapping = Maps.newHashMap();

            s3Configuration.getS3Category2BucketMappings().forEach(m -> {

                Try<Class<? extends IS3Category>> clazzTry = Try.of(() -> TLS3ClientImpl.s3CategoryClasses.stream()
                        .filter(is3Category -> (Objects.equals(Optional.ofNullable(is3Category)
                                .map(Class::getSimpleName)
                                .orElse(""), m.getS3Category())))
                        .findFirst().orElseThrow(() -> new Exception("s3Category class not found "
                                + m.getS3Category())));

                clazzTry.onSuccess(clazz -> {
                    mapping.put(clazz, m.getBucketList());
                });
            });

            s3Configuration.setS3Category2BucketMap(mapping);
            return mapping;
        }
    }

    /**
     * Prepend current environment to the path.
     *
     * @param path - Path to item in S3.
     * @return - Complete path.
     * @throws IllegalArgumentException - If environment is not set in S3Configuration
     */
    private String buildEnvironmentPath(String path) {
        if (StringUtils.isEmpty(s3Configuration.getEnvironment())) {
            throw new IllegalArgumentException("S3 Environment not configured");
        }

        return buildPath(s3Configuration.getEnvironment(), path);
    }

    /**
     * Prepend current environment and service name to the path.
     *
     * @param path - Path to item in S3.
     * @return - Compete path.
     * @throws IllegalArgumentException - If environment is not set in S3Configuration
     * @throws IllegalArgumentException - If service name is not set in S3Configuration
     */
    private String buildServicePath(String path) {
        if (StringUtils.isEmpty(s3Configuration.getEnvironment())) {
            throw new IllegalArgumentException("S3 Environment not configured");
        }
        if (StringUtils.isEmpty(s3Configuration.getServiceName())) {
            throw new IllegalArgumentException("S3 Service Name not configured");
        }

        return buildPath(s3Configuration.getEnvironment(), s3Configuration.getServiceName(), path);
    }

    /**
     * Combine path parts into a single path.
     *
     * @param parts Path parts
     * @return Complete path, with DELIMITER between each part
     * @implNote Package-private for the unit test.
     */
    @Override
    public String buildPath(String... parts) {
        List<String> trimmedParts = Arrays.stream(parts)
                .map(p -> StringUtils.stripStart(p, DELIMITER))
                .map(p -> StringUtils.stripEnd(p, DELIMITER))
                .collect(Collectors.toList());
        return StringUtils.join(trimmedParts, DELIMITER);
    }

    /**
     * Parse an s3:// path into bucket, relative path, and object id.
     * @param s3Path - path to parse
     * @return S3Path containing parsed path
     * @throws S3Exception - Exception when path of incorrect uri
     */
    @Override
    public S3Path parsePath(String s3Path) throws Exception {
        final String s3PrefixRegex = "s3.{0,2}//";
        if (!s3Path.matches(s3PrefixRegex + ".*$")) {
            throw new Exception("Could not parse non-s3 path. Must start with s3://");
        }

        String workingPath = s3Path.replaceFirst(s3PrefixRegex, "");

        String bucket = workingPath.substring(0, workingPath.indexOf("/"));
        workingPath = workingPath.replace(bucket + "/", "");

        String path = workingPath.substring(0, workingPath.lastIndexOf("/"));
        workingPath = workingPath.replace(path + "/", "");

        String id = workingPath;
        return new S3Path(bucket, path, id);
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

    @Override
    public S3Client getS3Client() {
        return this.s3Client;
    }

    @Override
    public S3AsyncClient getAsyncS3Client() {
        return this.s3AsyncClient;
    }
}
