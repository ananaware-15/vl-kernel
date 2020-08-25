package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.sdk.context.js.JsPromisify;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;

import java.util.Arrays;
import java.util.Map;
import java.util.Optional;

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
     * Uploads an object to S3.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param data        - Data to upload
     * @return A {@link PutObjectResponse} object containing the information returned by Amazon S3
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
     * @return A {@link PutObjectResponse} object containing the information returned by Amazon S3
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

    private Map<String, Object> toMap(PutObjectResponse putObjectResponse) {
        return Map.of(
                "expiration", defaultString(putObjectResponse.expiration()),
                "eTag", defaultString(putObjectResponse.eTag()),
                "versionId", defaultString(putObjectResponse.versionId()),
                "requestCharged", defaultString(putObjectResponse.requestChargedAsString())
        );
    }
}
