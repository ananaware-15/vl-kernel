package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.context.js.JsPromisify;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;
import software.amazon.awssdk.core.ResponseBytes;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import java.time.Instant;
import java.util.Arrays;
import java.util.Map;
import java.util.Optional;

import static org.apache.commons.lang3.BooleanUtils.toBoolean;
import static org.apache.commons.lang3.StringUtils.EMPTY;
import static org.apache.commons.lang3.StringUtils.defaultString;

public class S3ClientJs {

    private static final String S3TYPE_FAIL_FORMAT = "Invalid S3Type '%s', expecting one of "
            + Arrays.toString(S3TypeEnum.values());

    private final S3ClientRx delegate;
    private final JsPromisify jsPromisify;

    public S3ClientJs(S3ClientRx delegate, JsPromisify jsPromisify) {
        this.delegate = delegate;
        this.jsPromisify = jsPromisify;
    }

    /**
     * Check for existing object.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @return True if object exists; false otherwise
     */
    @HostAccess.Export
    public Value doesObjectExist(String s3Type, String keyRelative) {
        S3TypeEnum s3TypeEnum = convertS3Type(s3Type);
        var result = delegate.doesObjectExist(s3TypeEnum, keyRelative);
        return jsPromisify.toPromiseBoolean(result);
    }

    /**
     * Gets an object from S3.
     *
     * @param s3Type - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @return An object containing the metadata and contents of the object in S3; empty if object is not found
     */
    @HostAccess.Export
    public Value getObject(String s3Type, String keyRelative) {
        S3TypeEnum s3TypeEnum = convertS3Type(s3Type);
        var result = delegate.getObject(s3TypeEnum, keyRelative)
                .map(this::toMap)
                .defaultIfEmpty(Maps.newHashMap())
                .flatMapSingle(map -> Single.fromCallable(() -> map));
        return jsPromisify.toPromiseJson(result);
    }

    /**
     * Retrieves and decodes the contents of an S3 object to a String.
     *
     * @param s3Type - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @return String representation of the object in S3; empty string if the object is not found
     */
    @HostAccess.Export
    public Value getString(String s3Type, String keyRelative) {
        S3TypeEnum s3TypeEnum = convertS3Type(s3Type);
        var result = delegate.getString(s3TypeEnum, keyRelative)
                .defaultIfEmpty(EMPTY)
                .flatMapSingle(str -> Single.fromCallable(() -> str));
        return jsPromisify.toPromiseString(result);
    }

    /**
     * Uploads an object to S3.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param data        - Data to upload
     * @return An object containing the information returned by Amazon S3
     */
    @HostAccess.Export
    public Value putObject(String s3Type, String keyRelative, JsonObject data) {
        return putString(s3Type, keyRelative, Optional.ofNullable(data).map(JsonObject::encode).orElse(EMPTY));
    }

    /**
     * Encodes a String into the contents of an S3 object. String will be encoded to bytes with UTF-8 encoding.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param data        - Data to upload
     * @return An object containing the information returned by Amazon S3
     */
    @HostAccess.Export
    public Value putString(String s3Type, String keyRelative, String data) {
        S3TypeEnum s3TypeEnum = convertS3Type(s3Type);
        var result = delegate.putString(s3TypeEnum, keyRelative, data).map(this::toMap);
        return jsPromisify.toPromiseJson(result);
    }

    private S3TypeEnum convertS3Type(String s3Type) {
        return Try.ofNullable(s3Type)
                .map(String::toUpperCase)
                .map(S3TypeEnum::valueOf)
                .orElseThrow(ex -> new IllegalArgumentException(String.format(S3TYPE_FAIL_FORMAT, s3Type)));
    }

    private Map<String, Object> toMap(ResponseBytes<GetObjectResponse> getObjectResponseBytes) {
        GetObjectResponse getResponse = getObjectResponseBytes.response();
        Map<String, Object> metadata = Maps.newHashMap();
        metadata.put("deleteMarker", toBoolean(getResponse.deleteMarker()));
        metadata.put("acceptRanges", defaultString(getResponse.acceptRanges()));
        metadata.put("expiration", defaultString(getResponse.expiration()));
        metadata.put("restore", defaultString(getResponse.restore()));
        metadata.put("lastModified", toString(getResponse.lastModified()));
        metadata.put("contentLength", getResponse.contentLength());
        metadata.put("eTag", defaultString(getResponse.eTag()));
        metadata.put("versionId", defaultString(getResponse.versionId()));
        metadata.put("cacheControl", defaultString(getResponse.cacheControl()));
        metadata.put("contentDisposition", defaultString(getResponse.contentDisposition()));
        metadata.put("contentEncoding", defaultString(getResponse.contentEncoding()));
        metadata.put("contentLanguage", defaultString(getResponse.contentLanguage()));
        metadata.put("contentRange", defaultString(getResponse.contentRange()));
        metadata.put("contentType",defaultString(getResponse.contentType()));
        metadata.put("expires", toString(getResponse.expires()));

        return Map.of(
                "content", new JsonObject(getObjectResponseBytes.asUtf8String()).getMap(),
                "metadata", metadata
        );
    }

    private Map<String, Object> toMap(PutObjectResponse putObjectResponse) {
        return Map.of(
                "expiration", defaultString(putObjectResponse.expiration()),
                "eTag", defaultString(putObjectResponse.eTag()),
                "versionId", defaultString(putObjectResponse.versionId())
        );
    }

    private static String toString(Instant instant) {
        return Optional.ofNullable(instant).map(Instant::toString).orElse(EMPTY);
    }
}
