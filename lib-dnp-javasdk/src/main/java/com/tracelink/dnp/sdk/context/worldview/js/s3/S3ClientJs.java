package com.tracelink.dnp.sdk.context.worldview.js.s3;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.s3.presignedUrl.S3PresignedRequest;
import com.tracelink.dnp.api.context.worldview.s3.result.PutTagsResult;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.polyglot.js.Promise;
import com.tracelink.dnp.sdk.context.worldview.utils.S3Utils;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.models.js.JsArrayBuffer;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.wv.utils.common.util.schema.RftFileAttachment;
import com.tracelink.wv.utils.pipeline.rule.validator.FileStatus;
import io.reactivex.Single;
import io.vertx.core.json.JsonArray;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;
import software.amazon.awssdk.services.s3.model.CompletedPart;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.Tag;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import static org.apache.commons.lang3.StringUtils.EMPTY;

@SuppressWarnings({"unused", "MismatchedJavadocCode"})
public class S3ClientJs {

    private final S3ClientRx delegate;
    private final PolyglotInterop jsJava;

    public S3ClientJs(S3ClientRx delegate, PolyglotInterop jsJava) {
        this.delegate = delegate;
        this.jsJava = jsJava;
    }

    /**
     * Check for existing object.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param s3Options   - The {@link S3Options} object built using the {@link S3Options.Builder}
     * @return True if object exists; false otherwise
     */
    @JsFunction(description = "Check whether an object exists in S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = JsS3Options.class,
                            name = "s3Options",
                            description = "An options object containing optional parameters")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = Boolean.class,
                    description = "True if object exists; false otherwise"))
    @HostAccess.Export
    public Value doesObjectExist(String s3Type, String keyRelative, TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.doesObjectExist(s3TypeEnum, keyRelative, JsS3Options.toS3Options(s3Options));
        return jsJava.toAsyncBoolean(result);
    }

    /**
     * Check for existing object.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @return True if object exists; false otherwise
     */
    @JsFunction(description = "Check whether an object exists in S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = Boolean.class,
                    description = "True if object exists; false otherwise"))
    @HostAccess.Export
    public Value doesObjectExist(String s3Type, String keyRelative) {
        return doesObjectExist(s3Type, keyRelative, null);
    }

    /**
     * Perform a HEAD operation on an object
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param s3Options   - The {@link S3Options} object built using the {@link S3Options.Builder}
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Perform a HEAD operation on an object",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = JsS3Options.class,
                            name = "s3Options",
                            description = "An options object containing optional parameters")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsHeadObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value headObject(String s3Type, String keyRelative, TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.headObject(s3TypeEnum, keyRelative, JsS3Options.toS3Options(s3Options))
                .map(JsHeadObjectResponse::fromAwsResponse)
                .defaultIfEmpty(new JsHeadObjectResponse())
                .flatMapSingle(resp -> Single.fromCallable(() -> resp));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Perform a HEAD operation on an object
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Perform a HEAD operation on an object",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsHeadObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value headObject(String s3Type, String keyRelative) {
        return headObject(s3Type, keyRelative, null);
    }

    /**
     * Gets tags of an object from S3.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @return An object containing tags of the S3 object; empty if the object is not found.
     */
    @JsFunction(description = "Gets tags of an object from S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = GenericTLObject.class,
                    description = "An object containing the tags of the object in S3;"
                            + " empty if object is not found"))
    @HostAccess.Export
    public Value getTags(String s3Type, String keyRelative) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.getTags(s3TypeEnum, keyRelative, null)
                .defaultIfEmpty(Maps.newHashMap())
                .flatMapSingle(resp -> Single.fromCallable(() -> resp));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Gets tags of an object from S3.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param s3Options   - The {@link S3Options} object built using the {@link S3Options.Builder}
     * @return An object containing tags of the S3 object; empty if the object is not found.
     */
    @JsFunction(description = "Gets tags of an object from S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = JsS3Options.class,
                            name = "s3Options",
                            description = "An options object containing optional parameters")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = GenericTLObject.class,
                    description = "An object containing the tags of the object in S3;"
                            + " empty if object is not found"))
    @HostAccess.Export
    public Value getTags(String s3Type, String keyRelative, TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.getTags(s3TypeEnum, keyRelative, JsS3Options.toS3Options(s3Options))
                .defaultIfEmpty(Maps.newHashMap())
                .flatMapSingle(resp -> Single.fromCallable(() -> resp));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Puts tags of an object to S3. This API will:
     * a. Replace the existing tags on the object. Please read-modify-write to retain existing tags.
     * b. AWS currently supports a maximum of 10 tags on the object.
     * c. Tag Key can be maximum of 128 Unicode Characters in length.
     * d. Allowed characters are letters, numbers, spaces representable in UTF-8,
     *      and the following characters: _ . : / = + - @
     * e. Tag Keys are case-sensitive.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param tagList     - The tagList of the object to be persisted to S3
     * @param s3Options   - The S3Options can be used to set tags on a specific
     *                      version of the object stored stored in S3.
     * @return An object containing the response of the tag persist operation
     */
    @JsFunction(description = "Puts tags of an object from S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "tags",
                            description = "The tags to be persisted for the given object to S3"),
                    @JsParameter(type = JsS3Options.class,
                            name = "s3Options",
                            description = "An options object containing optional parameters")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsPutTagsResult.class,
                    description = "An object containing the response of the tag persist operation"))
    @HostAccess.Export
    public Value putTags(String s3Type,
                         String keyRelative,
                         TLJsonObject tagList,
                         TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.putTags(s3TypeEnum,
                        keyRelative,
                        tagList,
                        JsS3Options.toS3Options(s3Options))
                .flatMap(resp -> Single.fromCallable(() -> JsPutTagsResult.fromPutTagsResult(resp)));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Puts tags of an object to S3. This API will:
     * a. Replace the existing tags on the object. Please read-modify-write to retain existing tags.
     * b. AWS currently supports a maximum of 10 tags on the object.
     * c. Tag Key can be maximum of 128 Unicode Characters in length.
     * d. Allowed characters are letters, numbers, spaces representable in UTF-8,
     *      and the following characters: _ . : / = + - @
     * e. Tag Keys are case-sensitive.
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param tagList     - The tagList of the object to be persisted to S3
     * @return An object containing the response of the tag persist operation
     */
    @JsFunction(description = "Puts tags of an object from S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "tags",
                            description = "The tags to be persisted for the given object to S3")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsPutTagsResult.class,
                    description = "An object containing the response of the tag persist operation"))
    @HostAccess.Export
    public Value putTags(String s3Type,
                         String keyRelative,
                         TLJsonObject tagList) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.putTags(s3TypeEnum,
                        keyRelative,
                        tagList,
                        null)
                .flatMap(resp -> Single.fromCallable(() -> JsPutTagsResult.fromPutTagsResult(resp)));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Gets an object from S3.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param s3Options   - The {@link S3Options} object built using the {@link S3Options.Builder}
     * @return An object containing the metadata and contents of the object in S3; empty if object is not found
     */
    @JsFunction(description = "Gets metadata of an object from S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = JsS3Options.class,
                            name = "s3Options",
                            description = "An options object containing optional parameters")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = GenericTLObject.class,
                    description = "An object containing the metadata fields and data of the object in S3 as a String;"
                            + " empty if object is not found"))
    @HostAccess.Export
    public Value getMetadata(String s3Type, String keyRelative, TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.getMetadata(s3TypeEnum, keyRelative, JsS3Options.toS3Options(s3Options))
                .defaultIfEmpty(Maps.newHashMap())
                .flatMapSingle(resp -> Single.fromCallable(() -> resp));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Gets an object from S3.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @return An object containing the metadata and contents of the object in S3; empty if object is not found
     */
    @JsFunction(description = "Gets metadata of an object from S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = GenericTLObject.class,
                    description = "An object containing the metadata fields and data of the object in S3 as a String;"
                            + " empty if object is not found"))
    @HostAccess.Export
    public Value getMetadata(String s3Type, String keyRelative) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.getMetadata(s3TypeEnum, keyRelative, null)
                .defaultIfEmpty(Maps.newHashMap())
                .flatMapSingle(resp -> Single.fromCallable(() -> resp));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Gets an object from S3.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @return An object containing the metadata and contents of the object in S3; empty if object is not found
     */
    @JsFunction(description = "Gets an object from S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = GenericTLObject.class,
                    description = "An object containing the metadata fields and data of the object in S3 as a String;"
                            + " empty if object is not found"))
    @HostAccess.Export
    public Value getModeledObject(String s3Type, String keyRelative) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.getModeledObject(s3TypeEnum, keyRelative, null)
                .map(com.tracelink.dnp.utils.parser.JsonObject::getMap)
                .defaultIfEmpty(Maps.newHashMap())
                .flatMapSingle(resp -> Single.fromCallable(() -> resp));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Gets an object from S3.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param s3Options   - The {@link S3Options} object built using the {@link S3Options.Builder}
     * @return An object containing the metadata and contents of the object in S3; empty if object is not found
     */
    @JsFunction(description = "Gets an object from S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = JsS3Options.class,
                            name = "s3Options",
                            description = "An options object containing optional parameters")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = GenericTLObject.class,
                    description = "An object containing the metadata fields and data of the object in S3 as a String;"
                            + " empty if object is not found"))
    @HostAccess.Export
    public Value getModeledObject(String s3Type, String keyRelative, TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.getModeledObject(s3TypeEnum, keyRelative, JsS3Options.toS3Options(s3Options))
                .map(com.tracelink.dnp.utils.parser.JsonObject::getMap)
                .defaultIfEmpty(Maps.newHashMap())
                .flatMapSingle(resp -> Single.fromCallable(() -> resp));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Gets an object from S3 based on id where id is in the format S3BucketType#keyRelative.
     * Example of S3Enum#keyRelative is DYANMIC#test-folder/data.
     *
     * @param id - id of S3 data
     * @return An object containing the metadata and contents of the object in S3; empty if object is not found
     */
    @JsFunction(description = "Gets an object from S3 where id is in the format S3BucketType#keyRelative",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "id",
                            description = "S3 default Identifer")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = GenericTLObject.class,
                    description = "An object containing the metadata fields and data of the object in S3 as a String;"
                            + " empty if object is not found"))
    @HostAccess.Export
    public Value getModeledObject(String id) {
        return getModeledObject(id, (TLJsonObject) null);
    }

    /**
     * Gets an object from S3 based on id where id is in the format S3BucketType#keyRelative.
     * Example of S3Enum#keyRelative is DYANMIC#test-folder/data.
     *
     * @param id          - id of S3 data
     * @param s3Options   - The {@link S3Options} object built using the {@link S3Options.Builder}
     * @return An object containing the metadata and contents of the object in S3; empty if object is not found
     */
    @JsFunction(description = "Gets an object from S3 where id is in the format S3BucketType#keyRelative",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "id",
                            description = "S3 default identifer"),
                    @JsParameter(type = JsS3Options.class,
                            name = "s3Options",
                            description = "An options object containing optional parameters")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = GenericTLObject.class,
                    description = "An object containing the metadata fields and data of the object in S3 as a String;"
                            + " empty if object is not found"))
    @HostAccess.Export
    public Value getModeledObject(String id, TLJsonObject s3Options) {
        var result = delegate.getModeledObject(id, JsS3Options.toS3Options(s3Options))
                .map(com.tracelink.dnp.utils.parser.JsonObject::getMap)
                .defaultIfEmpty(Maps.newHashMap())
                .flatMapSingle(resp -> Single.fromCallable(() -> resp));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Gets an object from S3.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @return An ArrayBuffer of the object from S3; empty if object is not found
     */
    @JsFunction(description = "Gets an object from S3 as an ArrayBuffer",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = GenericTLObject.class,
                    description = "An ArrayBuffer of the object from S3;"
                            + " empty if object is not found"))
    @HostAccess.Export
    public Value getUnmodeledObjectAsBytes(String s3Type, String keyRelative) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.getUnmodeledObjectAsBytes(s3TypeEnum, keyRelative, null)
                .map(ByteBuffer::wrap)
                .defaultIfEmpty(ByteBuffer.allocate(0))
                .flatMapSingle(resp -> Single.fromCallable(() -> resp));
        return jsJava.toAsyncArrayBuffer(result);
    }

    /**
     * Gets an object from S3.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param s3Options   - The {@link S3Options} object built using the {@link S3Options.Builder}
     * @return An ArrayBuffer of the object from S3; empty if object is not found
     */
    @JsFunction(description = "Gets an object from S3 as an ArrayBuffer",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = JsS3Options.class,
                            name = "s3Options",
                            description = "An options object containing optional parameters")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = GenericTLObject.class,
                    description = "An ArrayBuffer of the object from S3;"
                            + " empty if object is not found"))
    @HostAccess.Export
    public Value getUnmodeledObjectAsBytes(String s3Type, String keyRelative, TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.getUnmodeledObjectAsBytes(s3TypeEnum, keyRelative, JsS3Options.toS3Options(s3Options))
                .map(ByteBuffer::wrap)
                .defaultIfEmpty(ByteBuffer.allocate(0))
                .flatMapSingle(resp -> Single.fromCallable(() -> resp));
        return jsJava.toAsyncArrayBuffer(result);
    }

    /**
     * Retrieves and decodes the contents of an S3 object to a String.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @return String representation of the object in S3; empty string if the object is not found
     */
    @JsFunction(description = "Retrieves and decodes the contents of an S3 object to a String",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = String.class,
                    description = "String representation of the object in S3;"
                            + " empty string if the object is not found"))
    @HostAccess.Export
    public Value getString(String s3Type, String keyRelative) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.getUnmodeledObjectAsBytes(s3TypeEnum, keyRelative, null)
                .map(String::new)
                .defaultIfEmpty(EMPTY)
                .flatMapSingle(str -> Single.fromCallable(() -> str));
        return jsJava.toAsyncString(result);
    }

    /**
     * Retrieves and decodes the contents of an S3 object to a String.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param s3Options   - The {@link S3Options} object built using the {@link S3Options.Builder}
     * @return String representation of the object in S3; empty string if the object is not found
     */
    @JsFunction(description = "Retrieves and decodes the contents of an S3 object to a String",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = JsS3Options.class,
                            name = "s3Options",
                            description = "An options object containing optional parameters")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = String.class,
                    description = "String representation of the object in S3;"
                            + " empty string if the object is not found"))
    @HostAccess.Export
    public Value getString(String s3Type, String keyRelative, TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.getUnmodeledObjectAsBytes(s3TypeEnum, keyRelative, JsS3Options.toS3Options(s3Options))
                .map(String::new)
                .defaultIfEmpty(EMPTY)
                .flatMapSingle(str -> Single.fromCallable(() -> str));
        return jsJava.toAsyncString(result);
    }

    /**
     * Uploads an object to S3.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param data        - Data to upload
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Uploads an object to S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "data",
                            description = "Data to upload")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsPutObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value putModeledObject(String s3Type, String keyRelative, TLJsonObject data) {
        return putModeledObject(s3Type, keyRelative, data, null);
    }

    /**
     * Uploads an object to S3.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param data        - Data to upload
     * @param s3Options   - Specific S3Options about the object to be uploaded
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Uploads an object to S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "data",
                            description = "Data to upload"),
                    @JsParameter(type = JsS3Options.class,
                            name = "s3Options",
                            description = "Specific S3Options about the object to be uploaded")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsPutObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value putModeledObject(String s3Type, String keyRelative, TLJsonObject data, TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.putModeledObject(
                s3TypeEnum,
                keyRelative,
                data,
                JsS3Options.toS3Options(s3Options)
        ).map(JsPutObjectResponse::fromAwsResponse);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Uploads an object to S3.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param data        - bytes to upload
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Uploads an object to S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = JsArrayBuffer.class,
                            name = "data",
                            description = "A typed array or an ArrayBuffer wrapping a ByteBuffer to be uploaded")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsPutObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value putUnmodeledObjectAsBytes(String s3Type, String keyRelative, byte[] data) {
        return putUnmodeledObjectAsBytes(s3Type, keyRelative, data, null);
    }

    /**
     * Uploads an object to S3.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param data        - bytes to upload
     * @param s3Options   - Specific S3Options about the object to be uploaded
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Uploads an object to S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = JsArrayBuffer.class,
                            name = "data",
                            description = "A typed array or an ArrayBuffer wrapping a ByteBuffer to be uploaded"),
                    @JsParameter(type = JsS3Options.class,
                            name = "jsS3Options",
                            description = "Specific S3Options about the object to be uploaded")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsPutObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value putUnmodeledObjectAsBytes(String s3Type, String keyRelative, byte[] data, TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.putUnmodeledObjectAsBytes(
                s3TypeEnum,
                keyRelative,
                data,
                JsS3Options.toS3Options(s3Options)
        ).map(JsPutObjectResponse::fromAwsResponse);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Encodes a String into the contents of an S3 object. String will be encoded to bytes with UTF-8 encoding.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param data        - Data to upload
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Encodes a String into the contents of an S3 object",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = String.class,
                            name = "data",
                            description = "Data to upload")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsPutObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value putString(String s3Type, String keyRelative, String data) {
        return putUnmodeledObjectAsBytes(s3Type, keyRelative, data.getBytes());
    }

    /**
     * Uploads an object to S3. Will fail if object does not already exist.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param data        - Data to upload
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Uploads an object to S3, will fail if object does not already exist",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "data",
                            description = "Data to upload")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsPutObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value updateModeledObject(String s3Type, String keyRelative, TLJsonObject data) {
        return updateModeledObject(s3Type, keyRelative, data, null);
    }

    /**
     * Uploads an object to S3. Will fail if object does not already exist.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param data        - Data to upload
     * @param s3Options   - Specific S3Options about the object to be uploaded
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Uploads an object to S3, will fail if object does not already exist",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "data",
                            description = "Data to upload"),
                    @JsParameter(type = JsS3Options.class,
                            name = "jsS3Options",
                            description = "Specific S3Options about the object to be uploaded")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsPutObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value updateModeledObject(String s3Type, String keyRelative, TLJsonObject data, TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.updateModeledObject(s3TypeEnum, keyRelative, data, JsS3Options.toS3Options(s3Options)
        ).map(JsPutObjectResponse::fromAwsResponse);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Updates an S3 object with the buffer argument.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param data        - Data to upload
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Updates an S3 object with the data argument, "
            + "will fail if object does not already exist",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = JsArrayBuffer.class,
                            name = "data",
                            description = "A typed array or an ArrayBuffer wrapping a ByteBuffer to be uploaded")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsPutObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value updateUnmodeledObjectAsBytes(String s3Type, String keyRelative, byte[] data) {
        return updateUnmodeledObjectAsBytes(s3Type, keyRelative, data, null);
    }

    /**
     * Updates an S3 object with the buffer argument.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param data        - Data to upload
     * @param s3Options   - Specific S3Options about the object to be uploaded
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Updates an S3 object with the data argument, "
            + "will fail if object does not already exist",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = JsArrayBuffer.class,
                            name = "data",
                            description = "A typed array or an ArrayBuffer wrapping a ByteBuffer to be uploaded"),
                    @JsParameter(type = JsS3Options.class,
                            name = "jsS3Options",
                            description = "Specific S3Options about the object to be uploaded")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsPutObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value updateUnmodeledObjectAsBytes(String s3Type, String keyRelative, byte[] data, TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.updateUnmodeledObjectAsBytes(s3TypeEnum,
                keyRelative,
                data,
                JsS3Options.toS3Options(s3Options)
        ).map(JsPutObjectResponse::fromAwsResponse);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Encodes a String into the contents of an S3 object. String will be encoded to bytes with UTF-8 encoding.
     * Will fail if object does not already exist.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param data        - Data to upload
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Encodes a String into the contents of an S3 object, "
            + "will fail if object does not already exist",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = String.class,
                            name = "data",
                            description = "Data to upload")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsPutObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value updateString(String s3Type, String keyRelative, String data) {
        return updateUnmodeledObjectAsBytes(s3Type, keyRelative, data.getBytes());
    }

    /**
     * Returns a list of summary information about the objects in the specified
     * bucket. List results are <i>always</i> returned in lexicographic (alphabetical) order.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Returns a list of summary information about the objects in the specified bucket. "
            + "List results are always returned in lexicographic (alphabetical) order. "
            + "If the response object indicates the results are truncated more objects remain, use "
            + "'listNextBatchOfObjects' with the continuationToken to retrieve the next batch.",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsListObjectsResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value listObjects(String s3Type, String keyRelative) {
        return listObjects(s3Type, keyRelative, null);
    }

    /**
     * Returns a list of summary information about the objects in the specified
     * bucket. List results are <i>always</i> returned in lexicographic (alphabetical) order.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param s3Options   - Specific S3Options about the object to be uploaded
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Returns a list of summary information about the objects in the specified bucket. "
            + "List results are always returned in lexicographic (alphabetical) order. "
            + "If the response object indicates the results are truncated more objects remain, use "
            + "'listNextBatchOfObjects' with the continuationToken to retrieve the next batch.",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = JsS3Options.class,
                            name = "jsS3Options",
                            description = "Specific S3Options about the object to be uploaded")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsListObjectsResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value listObjects(String s3Type, String keyRelative, TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.listObjects(s3TypeEnum,
                keyRelative,
                JsS3Options.toS3Options(s3Options))
                .map(JsListObjectsResponse::fromAwsResponse)
                .defaultIfEmpty(new JsListObjectsResponse())
                .flatMapSingle(resp -> Single.fromCallable(() -> resp));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Used to fetch the next batch of object listings from S3 following an initial call to {@code listObjects}.
     *
     * @param s3Type            - S3 compartment type
     * @param keyRelative       - Message specific suffix string to be appended to keyPrefix
     * @param continuationToken - The AWS S3 metadata field representing the next page of results
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Returns the next batch of summary information about the objects in the bucket. "
            + "List results are always returned in lexicographic (alphabetical) order. "
            + "If the response object indicates the results are truncated more objects remain, use "
            + "'listNextBatchOfObjects' with the continuationToken to retrieve the next batch.",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = String.class,
                            name = "continuationToken",
                            description = "The AWS S3 metadata field representing the next page of results")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsListObjectsResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value listNextBatchOfObjects(String s3Type, String keyRelative, String continuationToken) {
        return listNextBatchOfObjects(s3Type, keyRelative, continuationToken, null);
    }

    /**
     * Used to fetch the next batch of object listings from S3 following an initial call to {@code listObjects}.
     *
     * @param s3Type            - S3 compartment type
     * @param keyRelative       - Message specific suffix string to be appended to keyPrefix
     * @param continuationToken - The AWS S3 metadata field representing the next page of results
     * @param s3Options         - Specific S3Options about the object to be uploaded
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Returns the next batch of summary information about the objects in the bucket. "
            + "List results are always returned in lexicographic (alphabetical) order. "
            + "If the response object indicates the results are truncated more objects remain, use "
            + "'listNextBatchOfObjects' with the continuationToken to retrieve the next batch.",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = String.class,
                            name = "continuationToken",
                            description = "The AWS S3 metadata field representing the next page of results"),
                    @JsParameter(type = JsS3Options.class,
                            name = "s3Options",
                            description = "Specific S3Options about the object to be uploaded")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsListObjectsResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value listNextBatchOfObjects(String s3Type,
                                        String keyRelative,
                                        String continuationToken,
                                        TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.listNextBatchOfObjects(s3TypeEnum,
                keyRelative,
                continuationToken,
                JsS3Options.toS3Options(s3Options))
                .map(JsListObjectsResponse::fromAwsResponse)
                .defaultIfEmpty(new JsListObjectsResponse())
                .flatMapSingle(resp -> Single.fromCallable(() -> resp));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Used to fetch versions and delete markers associated with the object.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Returns versions and delete markers associated with the object",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = String.class,
                            name = "continuationToken",
                            description = "The AWS S3 metadata field representing the next page of results")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsListObjectsResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value listObjectVersions(String s3Type, String keyRelative) {
        return listObjectVersions(s3Type, keyRelative, null);
    }

    /**
     * Used to fetch versions and delete markers associated with the object.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param s3Options   - The {@link S3Options} object built using the {@link S3Options.Builder}
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Returns versions and delete markers associated with the object",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = String.class,
                            name = "continuationToken",
                            description = "The AWS S3 metadata field representing the next page of results"),
                    @JsParameter(type = JsS3Options.class,
                            name = "s3Options",
                            description = "An options object containing optional parameters")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsListObjectVersionsResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value listObjectVersions(String s3Type, String keyRelative, TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.listObjectVersions(s3TypeEnum,
                keyRelative,
                JsS3Options.toS3Options(s3Options))
                .map(JsListObjectVersionsResponse::fromAwsResponse)
                .defaultIfEmpty(new JsListObjectVersionsResponse())
                .flatMapSingle(resp -> Single.fromCallable(() -> resp));
        return jsJava.toAsyncObject(result);
    }

    /**
     * Delete an object from S3.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @return True if the item was deleted; false otherwise
     */
    @JsFunction(description = "Delete an object from S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = Boolean.class,
                    description = "True if the item was deleted; false otherwise"))
    @HostAccess.Export
    public Value deleteObject(String s3Type, String keyRelative) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.deleteObject(s3TypeEnum, keyRelative);
        return jsJava.toAsyncBoolean(result);
    }

    /**
     * Delete a list of objects from S3.
     *
     * @param s3Type       - S3 compartment type
     * @param keyRelatives - A list of message specific suffix string to be appended to keyPrefix
     * @return A list of the keys that were successfully deleted.
     */
    @JsFunction(description = "Delete a list of objects from S3.",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            isArray = true,
                            name = "keyRelatives",
                            description = "A list of message specific suffix string to be appended to keyPrefix")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsDeleteObjectsResponseV1.class,
                    description = "A list of the keys that were successfully deleted."))
    @HostAccess.Export
    public Value deleteObjects(String s3Type, List<String> keyRelatives) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.deleteObjects(s3TypeEnum, keyRelatives)
                .map(JsDeleteObjectsResponseV1::fromAwsResponse);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Delete an object from S3.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param s3Options   - The {@link S3Options} object built using the {@link S3Options.Builder}
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Delete an object from S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = JsS3Options.class,
                            name = "s3Options",
                            description = "An options object containing optional parameters")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsDeleteObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value deleteObjectV2(String s3Type, String keyRelative, TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.deleteObjectV2(
                s3TypeEnum,
                keyRelative,
                JsS3Options.toS3Options(s3Options)
        ).map(JsDeleteObjectResponse::fromAwsResponse);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Delete an object from S3.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Delete an object from S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsDeleteObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value deleteObjectV2(String s3Type, String keyRelative) {
        return deleteObjectV2(s3Type, keyRelative, null);
    }

    /**
     * Delete a list of objects from S3.
     *
     * @param s3Type       - S3 compartment type
     * @param keyRelatives - A list of message specific suffix string to be appended to keyPrefix
     * @param s3Options    - The {@link S3Options} object built using the {@link S3Options.Builder}
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Delete a list of objects from S3.",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            isArray = true,
                            name = "keyRelatives",
                            description = "A list of message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = JsS3Options.class,
                            name = "s3Options",
                            description = "An options object containing optional parameters")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsDeleteObjectsResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value deleteObjectsV2(String s3Type, List<String> keyRelatives, TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.deleteObjectsV2(
                s3TypeEnum,
                keyRelatives,
                JsS3Options.toS3Options(s3Options)
        ).map(JsDeleteObjectsResponse::fromAwsResponse);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Delete a list of objects from S3.
     *
     * @param s3Type       - S3 compartment type
     * @param keyRelatives - A list of message specific suffix string to be appended to keyPrefix
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Delete a list of objects from S3.",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            isArray = true,
                            name = "keyRelatives",
                            description = "A list of message specific suffix string to be appended to keyPrefix")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsDeleteObjectsResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value deleteObjectsV2(String s3Type, List<String> keyRelatives) {
        return deleteObjectsV2(s3Type, keyRelatives, null);
    }

    /**
     * Generate a pre-signed URL for a given S3 object.
     *
     * @param s3Type                     - S3 compartment type
     * @param keyRelative                - Message specific suffix string to be appended to keyPrefix
     * @param signatureDurationInMinutes - The duration of validity of the presigned URL
     * @param s3Options                  - S3Options to have optional "customFilenameForDownload"
     * @return A pre-signed URL for the requested S3 object
     */
    @JsFunction(description = "Generate a pre-signed URL for a given S3 object",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = Integer.class,
                            name = "signatureDurationInMinutes",
                            description = "The duration of validity of the pre-signed URL"),
                    @JsParameter(type = JsS3Options.class,
                            name = "s3Options",
                            description = "S3Options to input optional field to set a custom filename to download")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = String.class,
                    description = "A pre-signed URL for the requested S3 object"))
    @HostAccess.Export
    public Value getPresignedUrl(
            String s3Type,
            String keyRelative,
            int signatureDurationInMinutes,
            TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        S3Options s3OptionsJava = JsS3Options.toS3Options(s3Options);
        var result = delegate.getPresignedUrl(s3TypeEnum, keyRelative, signatureDurationInMinutes, s3OptionsJava);
        return jsJava.toAsyncString(result);
    }

    /**
     * Fetch an S3 object for a given pre-signed URL.
     *
     * @param presignedUrl - Pre-signed URL for an S3 object
     * @return The S3 object
     */
    @JsFunction(description = "Fetch an S3 object for a given pre-signed URL",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "presignedUrl",
                            description = "Pre-signed URL for an S3 object")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = String.class,
                    description = "The S3 object as a String"))
    @HostAccess.Export
    public Value getPresignedObjectString(String presignedUrl) {
        var result = delegate.getPresignedObjectBytes(presignedUrl)
                .map(bytes -> new String(bytes, StandardCharsets.UTF_8));
        return jsJava.toAsyncString(result);
    }

    /**
     * Fetch an S3 object for a given pre-signed URL.
     *
     * @param presignedUrl - Pre-signed URL for an S3 object
     * @return The S3 object
     */
    @JsFunction(description = "Fetch an S3 object for a given pre-signed URL",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "presignedUrl",
                            description = "Pre-signed URL for an S3 object")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = GenericTLObject.class,
                    description = "An ArrayBuffer of the pre-signed url; empty if object is not found"))
    @HostAccess.Export
    public Value getPresignedObjectBytes(String presignedUrl) {
        var result = delegate.getPresignedObjectBytes(presignedUrl)
                .map(ByteBuffer::wrap);
        return jsJava.toAsyncArrayBuffer(result);
    }

    /**
     * Put an S3 object for a given pre-signed URL.
     *
     * @param presignedUrl - Pre-signed URL for an S3 object
     * @param data        - Data to upload
     * @return The S3 object
     */
    @JsFunction(description = "Put an S3 object for a given pre-signed URL",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "presignedUrl",
                            description = "Pre-signed URL for an S3 object"),
                    @JsParameter(type = JsArrayBuffer.class,
                            name = "data",
                            description = "A typed array or an ArrayBuffer wrapping a ByteBuffer to be uploaded")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsPutPresignedObjectBytesResponse.class,
                    description = "A JSON response that contains status code and http header"))
    @HostAccess.Export
    public Value putPresignedObjectBytes(String presignedUrl, byte[] data) {
        return putPresignedObjectBytes(presignedUrl, data, null);
    }

    /**
     * Put an S3 object for a given pre-signed URL.
     *
     * @param presignedUrl - Pre-signed URL for an S3 object
     * @param data        - Data to upload
     * @param urlParams  The parameters used when creating presigned URL e.g. Content-Type
     * @return The S3 object
     */
    @JsFunction(description = "Put an S3 object for a given pre-signed URL",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "presignedUrl",
                            description = "Pre-signed URL for an S3 object"),
                    @JsParameter(type = JsArrayBuffer.class,
                            name = "data",
                            description = "A typed array or an ArrayBuffer wrapping a ByteBuffer to be uploaded"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "urlParams",
                            description = "The parameters used when creating presigned URL e.g. Content-Type")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsPutPresignedObjectBytesResponse.class,
                    description = "A JSON response that contains status code and http header"))
    @HostAccess.Export
    public Value putPresignedObjectBytes(String presignedUrl, byte[] data, TLJsonObject urlParams) {
        var result = delegate.putPresignedObjectBytes(
                presignedUrl,
                data,
                JsS3PresignedUrlParams.toS3PresignedUrlParams(urlParams))
                .map(JsPutPresignedObjectBytesResponse::fromAwsResponse);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Create an S3 multipart upload response.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @return The S3 create multipart upload response.
     */
    @JsFunction(description = "Create an S3 multipart upload response",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsCreateMultipartUploadResponse.class,
                    description = "The S3 create multipart upload response"))
    @HostAccess.Export
    public Value createMultipartUpload(String s3Type, String keyRelative) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.createMultipartUpload(s3TypeEnum, keyRelative)
                .map(JsCreateMultipartUploadResponse::fromAwsResponse);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Upload a single part into s3 as part of multipart upload.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param buffer      - ByteBuffer part content to be uploaded to s3 as string
     * @param partNumber  - Part number of part being uploaded. This is a positive integer between 1 and 10,000
     * @param uploadId    - Upload ID identifying the multipart upload whose part is being uploaded.
     *                    This id can be retrieved by calling uploadId() on CreateMultipartUploadResponse returned by
     *                    {@link #createMultipartUpload(String, String)}
     * @return {@code Single<CompletedPart>} representing the completed part.
     *         This is needed to complete the upload process
     *         to be passed as an item of a collection to completeMultipartUpload.
     */
    @JsFunction(description = "Upload a single part into s3 as part of multipart upload",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = String.class,
                            name = "buffer",
                            description = "Buffer part content to be uploaded to s3 as a string"),
                    @JsParameter(type = Integer.class,
                            name = "partNumber",
                            description = "Part number of part being uploaded. "
                                    + "This is a positive integer between 1 and 10,000"),
                    @JsParameter(type = String.class,
                            name = "uploadId",
                            description = "Upload ID identifying the multipart upload whose part is being uploaded. "
                                    + "This id can be retrieved by calling uploadId() on CreateMultipartUploadResponse "
                                    + "returned by createMultipartUpload(S3TypeEnum, String)")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsCompletedPart.class,
                    description = "The S3 equivalent of CompletedPart"))
    @HostAccess.Export
    public Value uploadPart(String s3Type, String keyRelative, String buffer, Integer partNumber, String uploadId) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.uploadPart(s3TypeEnum,
                keyRelative,
                ByteBuffer.wrap(buffer.getBytes()),
                partNumber,
                uploadId)
                .map(JsCompletedPart::fromAws);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Complete a multipart upload.
     *
     * @param s3Type      S3 compartment type
     * @param keyRelative message specific suffix string to be appended to keyPrefix
     * @param parts       Collection of CompletedPart data types.
     * @param uploadId    Upload ID identifying the multipart upload whose part is being uploaded.
     *                    This id can be retrieved by calling uploadId() on {@link CreateMultipartUploadResponse}
     *                    returned by {@link #createMultipartUpload(String, String)}
     * @return {@code Single<CompleteMultipartUploadResponse>} representing the response
     */
    @JsFunction(description = "Complete a multipart upload.",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = GenericTLObject.class,
                            isArray = true,
                            name = "parts",
                            description = "Collection of objects"),
                    @JsParameter(type = Integer.class,
                            name = "uploadId",
                            description = "Upload ID identifying the multipart upload whose part is being uploaded. "
                                    + "This id can be retrieved by calling uploadId() on "
                                    + "{@link CreateMultipartUploadResponse} returned by "
                                    + "{@link #createMultipartUpload(String, String)}")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsCompleteMultipartUploadResponse.class,
                    description = "The S3 equivalent of CompleteMultipartUploadResponse"))
    @HostAccess.Export
    public Value completeMultipartUpload(String s3Type,
                                         String keyRelative,
                                         JsonArray parts,
                                         String uploadId) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);

        Single<List<CompletedPart>> singleWithParts = Try.of(() -> parts.stream()
                .map(io.vertx.core.json.JsonObject.class::cast)
                .map(jo -> jo.mapTo(JsCompletedPart.class))
                .map(JsCompletedPart::toAws)
                .collect(Collectors.toList()))
                .toSingle();

        var result =
                singleWithParts.flatMap(awsParts ->
                        delegate.completeMultipartUpload(s3TypeEnum, keyRelative, awsParts, uploadId))
                        .map(JsCompleteMultipartUploadResponse::fromAwsResponse);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Abort a multipart upload.
     *
     * @param s3Type      S3 compartment type
     * @param keyRelative message specific suffix string to be appended to keyPrefix
     * @param uploadId    Upload ID identifying the multipart upload whose part is being uploaded.
     *                    This id can be retrieved by calling uploadId() on {@link CreateMultipartUploadResponse}
     *                    returned by {@link #createMultipartUpload(String, String)}
     * @return {@code Single<CompleteMultipartUploadResponse>} representing the response
     */
    @JsFunction(description = "Abort a multipart upload.",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = Integer.class,
                            name = "uploadId",
                            description = "Upload ID identifying the multipart upload whose part is being uploaded. "
                                    + "This id can be retrieved by calling uploadId() on "
                                    + "{@link CreateMultipartUploadResponse} returned by "
                                    + "{@link #createMultipartUpload(String, String)}")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsAbortMultipartUploadResponse.class,
                    description = "The S3 equivalent of JsAbortMultipartUploadResponse"))
    @HostAccess.Export
    public Value abortMultipartUpload(String s3Type,
                                      String keyRelative,
                                      String uploadId) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);

        var result = delegate.abortMultipartUpload(s3TypeEnum, keyRelative, uploadId)
                .map(JsAbortMultipartUploadResponse::fromAwsResponse);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Generate a presigned-url.
     *
     * @param requestType S3 Presigned URL Request Type
     * @param request     S3 Presigned URL Request
     * @return {@code Single<String>} representing the response
     */
    @JsFunction(description = "Generate a presigned-url.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "requestType",
                            description = "S3 presigned request type"),
                    @JsParameter(type = JsS3PresignedRequest.class,
                            name = "request",
                            description = "S3 presigned request"),
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = String.class,
                    description = "The presigned url"))
    @HostAccess.Export
    public Value generatePresignedUrl(String requestType, TLJsonObject request) {

        S3PresignedRequest presignedRequest = null;
        JsS3PresignedRequestType.S3PresignedRequestType s3PresignedRequestType =
                JsS3PresignedRequestType.convert(requestType);
        if (s3PresignedRequestType == JsS3PresignedRequestType.S3PresignedRequestType.GET_OBJECT) {
            presignedRequest = JsS3PresignedToGetRequest.toS3PresignedToGetRequest(request);
        } else if (s3PresignedRequestType == JsS3PresignedRequestType.S3PresignedRequestType.PUT_OBJECT) {
            presignedRequest = JsS3PresignedToPutRequest.toS3PresignedToPutRequest(request);
        }

        var result = delegate.generatePresignedUrl(presignedRequest);
        return jsJava.toAsyncString(result);
    }

    /**
     * Generate a presigned-url V2.
     *
     * @param requestType S3 Presigned URL Request Type
     * @param request     S3 Presigned URL Request
     * @return {@code Single<String>} representing the response
     */
    @JsFunction(description = "Generate a presigned-url with server side encryption enabled by default",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "requestType",
                            description = "S3 presigned request type"),
                    @JsParameter(type = JsS3PresignedRequest.class,
                            name = "request",
                            description = "S3 presigned request"),
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = String.class,
                    description = "The presigned url"))
    @HostAccess.Export
    public Value generatePresignedUrlV2(String requestType, TLJsonObject request) {

        S3PresignedRequest presignedRequest = null;
        JsS3PresignedRequestType.S3PresignedRequestType s3PresignedRequestType =
                JsS3PresignedRequestType.convert(requestType);
        if (s3PresignedRequestType == JsS3PresignedRequestType.S3PresignedRequestType.GET_OBJECT) {
            presignedRequest = JsS3PresignedToGetRequest.toS3PresignedToGetRequest(request);
        } else if (s3PresignedRequestType == JsS3PresignedRequestType.S3PresignedRequestType.PUT_OBJECT) {
            presignedRequest = JsS3PresignedToPutRequest.toS3PresignedToPutRequest(request);
        }

        var result = delegate.generatePresignedUrlV2(presignedRequest);
        return jsJava.toAsyncString(result);
    }

    /**
     * Copy an object from a source s3Type and keyRelative to a destination s3Type and keyRelative.
     *
     * @param sourceS3Type           Source S3 type
     * @param sourceKeyRelative      Source key relative
     * @param destinationS3Type      Destination S3 type
     * @param destinationKeyRelative Destination key relative
     * @param s3Options              The {@link S3Options} object built using the {@link S3Options.Builder}
     * @return {@code Single<String>} representing the response
     */
    @JsFunction(description = "Copy an object from a source s3Type and keyRelative to a "
            + "destination s3Type and keyRelative.",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "sourceS3Type",
                            description = "Source S3 type"),
                    @JsParameter(type = String.class,
                            name = "sourceKeyRelative",
                            description = "Source key relative"),
                    @JsParameter(type = JsS3Type.class,
                            name = "destinationS3Type",
                            description = "Destination S3 type"),
                    @JsParameter(type = String.class,
                            name = "destinationKeyRelative",
                            description = "Destination key relative"),
                    @JsParameter(type = JsS3Options.class,
                            name = "s3Options",
                            description = "An options object containing optional parameters")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsPutObjectResponse.class,
                    description = "The S3 equivalent of PutObjectResponse"))
    @HostAccess.Export
    public Value copyObject(String sourceS3Type, String sourceKeyRelative,
                            String destinationS3Type, String destinationKeyRelative, TLJsonObject s3Options) {

        S3TypeEnum sourceS3TypeEnum = JsS3Type.convert(sourceS3Type);
        S3TypeEnum destinationS3TypeEnum = JsS3Type.convert(destinationS3Type);

        var result = delegate.copyObject(sourceS3TypeEnum, sourceKeyRelative,
                destinationS3TypeEnum, destinationKeyRelative, JsS3Options.toS3Options(s3Options))
                .map(JsPutObjectResponse::fromAwsResponse);

        return jsJava.toAsyncObject(result);
    }

    /**
     * Copy an object from a source s3Type and keyRelative to a destination s3Type and keyRelative.
     *
     * @param sourceS3Type           Source S3 type
     * @param sourceKeyRelative      Source key relative
     * @param destinationS3Type      Destination S3 type
     * @param destinationKeyRelative Destination key relative
     * @return {@code Single<String>} representing the response
     */
    @JsFunction(description = "Copy an object from a source s3Type and keyRelative to a "
            + "destination s3Type and keyRelative.",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "sourceS3Type",
                            description = "Source S3 type"),
                    @JsParameter(type = String.class,
                            name = "sourceKeyRelative",
                            description = "Source key relative"),
                    @JsParameter(type = JsS3Type.class,
                            name = "destinationS3Type",
                            description = "Destination S3 type"),
                    @JsParameter(type = String.class,
                            name = "destinationKeyRelative",
                            description = "Destination key relative"),
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsPutObjectResponse.class,
                    description = "The S3 equivalent of PutObjectResponse"))
    @HostAccess.Export
    public Value copyObject(String sourceS3Type, String sourceKeyRelative,
                            String destinationS3Type, String destinationKeyRelative) {
        return copyObject(sourceS3Type, sourceKeyRelative, destinationS3Type, destinationKeyRelative, null);
    }


    /**
     * Copy an object from a presigned URL source to a destination s3Type and keyRelative.
     *
     * @param sourcePresignedUrl     Source key relative
     * @param destinationS3Type      Destination S3 type
     * @param destinationKeyRelative Destination key relative
     * @return {@code Single<String>} representing the response
     */
    @JsFunction(description = "Copy an object from a source s3Type and keyRelative to a "
            + "destination s3Type and keyRelative.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "sourcePresignedUrl",
                            description = "Presigned URL of source object"),
                    @JsParameter(type = JsS3Type.class,
                            name = "destinationS3Type",
                            description = "Destination S3 type"),
                    @JsParameter(type = String.class,
                            name = "destinationKeyRelative",
                            description = "Destination key relative"),
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsPutObjectResponse.class,
                    description = "The S3 equivalent of CopyObjectResponse"))
    @HostAccess.Export
    public Value copyPresignedUrlObject(String sourcePresignedUrl,
                                        String destinationS3Type, String destinationKeyRelative) {

        S3TypeEnum destinationS3TypeEnum = JsS3Type.convert(destinationS3Type);

        var result = delegate.copyPresignedURLObject(sourcePresignedUrl,
                destinationS3TypeEnum, destinationKeyRelative)
                .map(JsPutObjectResponse::fromAwsResponse);

        return jsJava.toAsyncObject(result);
    }

    /**
     * Copy an object from a presigned URL source to a destination s3Type and keyRelative
     * with supplied Process Network Id
     *
     * @param sourcePresignedUrl     Source key relative
     * @param destinationS3Type      Destination S3 type
     * @param destinationKeyRelative Destination key relative
     * @param processNetworkId       Process Network Id
     * @return {@code Single<String>} representing the response
     */
    @JsFunction(description = "Copy an object from a source s3Type and keyRelative to a "
            + "destination s3Type and keyRelative.",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "sourcePresignedUrl",
                            description = "Presigned URL of source object"),
                    @JsParameter(type = JsS3Type.class,
                            name = "destinationS3Type",
                            description = "Destination S3 type"),
                    @JsParameter(type = String.class,
                            name = "destinationKeyRelative",
                            description = "Destination key relative"),
                    @JsParameter(type = String.class,
                            name = "processNetworkId",
                            description = "Process Network Id"),
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsPutObjectResponse.class,
                    description = "The S3 equivalent of CopyObjectResponse"))
    @HostAccess.Export
    public Value copyPresignedUrlObject(String sourcePresignedUrl,
                                        String destinationS3Type, String destinationKeyRelative,
                                        String processNetworkId) {

        S3TypeEnum destinationS3TypeEnum = JsS3Type.convert(destinationS3Type);

        var result = delegate.copyPresignedURLObject(sourcePresignedUrl,
                        destinationS3TypeEnum, destinationKeyRelative, processNetworkId)
                .map(JsPutObjectResponse::fromAwsResponse);

        return jsJava.toAsyncObject(result);
    }

    /**
     * Uploads a base64Encoded object to S3.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param base64Encoded        - base64Encoded string data to upload
     * @param s3Options   - Specific S3Options about the object to be uploaded
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Uploads an object to S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = String.class,
                            name = "base64Encoded",
                            description = "base64Encoded string to upload"),
                    @JsParameter(type = JsS3Options.class,
                            name = "jsS3Options",
                            description = "Specific S3Options about the object to be uploaded")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsPutObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value putUnmodeledObjectAsBase64Encoded(String s3Type, String keyRelative, String base64Encoded,
                                                   TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);

        var result = delegate.putUnmodeledObjectAsBase64Encoded(
                s3TypeEnum,
                keyRelative,
                base64Encoded,
                JsS3Options.toS3Options(s3Options)
        ).map(JsPutObjectResponse::fromAwsResponse);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Uploads a base64Encoded object to S3.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param base64Encoded        - base64Encoded string data to upload
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Uploads an object to S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = String.class,
                            name = "base64Encoded",
                            description = "base64Encoded string to upload"),

            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsPutObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value putUnmodeledObjectAsBase64Encoded(String s3Type, String keyRelative, String base64Encoded) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);

        var result = delegate.putUnmodeledObjectAsBase64Encoded(
                s3TypeEnum,
                keyRelative,
                base64Encoded,
                null
        ).map(JsPutObjectResponse::fromAwsResponse);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Updates an S3 object with the base64 encoded string argument.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param base64Encoded        - base64Encoded string data to upload
     * @param s3Options   - Specific S3Options about the object to be uploaded
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Updates an S3 object with the data argument, "
            + "will fail if object does not already exist",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = String.class,
                            name = "base64Encoded",
                            description = "base64Encoded string to upload"),
                    @JsParameter(type = JsS3Options.class,
                            name = "jsS3Options",
                            description = "Specific S3Options about the object to be uploaded")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsPutObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value updateUnmodeledObjectAsBase64Encoded(String s3Type, String keyRelative, String base64Encoded,
                                                      TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.updateUnmodeledObjectAsBase64Encoded(s3TypeEnum,
                keyRelative,
                base64Encoded,
                JsS3Options.toS3Options(s3Options)
        ).map(JsPutObjectResponse::fromAwsResponse);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Updates an S3 object with the base64 encoded string argument.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param base64Encoded        - base64Encoded string data to upload
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Updates an S3 object with the data argument, "
            + "will fail if object does not already exist",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = String.class,
                            name = "base64Encoded",
                            description = "base64Encoded string to upload")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsPutObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value updateUnmodeledObjectAsBase64Encoded(String s3Type, String keyRelative, String base64Encoded) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.updateUnmodeledObjectAsBase64Encoded(s3TypeEnum,
                keyRelative,
                base64Encoded,
                null
        ).map(JsPutObjectResponse::fromAwsResponse);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Gets an object as base64 encoded string from S3.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param s3Options   - The {@link S3Options} object built using the {@link S3Options.Builder}
     * @return A base64 encoded string  of the object from S3; empty string if object is not found
     */
    @JsFunction(description = "Gets an object from S3 as an Base64 encoded string",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = JsS3Options.class,
                            name = "s3Options",
                            description = "An options object containing optional parameters")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = String.class,
                    description = "A base64 encoded string of the object from S3;"
                            + " empty if object is not found"))
    @HostAccess.Export
    public Value getUnmodeledObjectAsBase64Encoded(String s3Type, String keyRelative, TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.getUnmodeledObjectAsBase64Encoded(s3TypeEnum, keyRelative,
                        JsS3Options.toS3Options(s3Options))
                .defaultIfEmpty("")
                .flatMapSingle(resp -> Single.fromCallable(() -> resp));
        return jsJava.toAsyncString(result);
    }

    /**
     * Gets an object as base64 encoded string from S3.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @return A base64 encoded string  of the object from S3; empty string if object is not found
     */
    @JsFunction(description = "Gets an object from S3 as an ArrayBuffer",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = String.class,
                    description = "A base64Encoded string of the object from S3;"
                            + " empty if object is not found"))
    @HostAccess.Export
    public Value getUnmodeledObjectAsBase64Encoded(String s3Type, String keyRelative) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.getUnmodeledObjectAsBase64Encoded(s3TypeEnum, keyRelative,null)
                .defaultIfEmpty("")
                .flatMapSingle(resp -> Single.fromCallable(() -> resp));
        return jsJava.toAsyncString(result);
    }

    /**
     * Fetch an S3 object for a given pre-signed URL.
     *
     * @param presignedUrl - Pre-signed URL for an S3 object
     * @return The Sbase64 encoded 3 object
     */
    @JsFunction(description = "Fetch a base64 encoded object for a given pre-signed URL",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "presignedUrl",
                            description = "Pre-signed URL for an S3 object")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = GenericTLObject.class,
                    description = "A base64 encoded string of the pre-signed url; empty if object is not found"))
    @HostAccess.Export
    public Value getPresignedObjectAsBase64Encoded(String presignedUrl) {
        var result = delegate.getPresignedObjectAsBase64Encoded(presignedUrl);
        return jsJava.toAsyncString(result);
    }

    /**
     * Delete an object from S3 where id is in
     * the format S3BucketType#keyRelative. Example of S3Enum#keyRelative is DYNAMIC#test-folder/data.
     *
     * @param id      - S3 default identifer
     * @param s3Options   - The {@link S3Options} object built using the {@link S3Options.Builder}
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Delete an object from S3 where id "
            + "is in the format S3BucketType#keyRelative",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "id",
                            description = "S3 default identifer"),
                    @JsParameter(type = JsS3Options.class,
                            name = "s3Options",
                            description = "An options object containing optional parameters")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsDeleteObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value deleteModeledObject(String id, TLJsonObject s3Options) {
        var result = delegate.deleteModeledObject(
                id,
                JsS3Options.toS3Options(s3Options)
        ).map(JsDeleteObjectResponse::fromAwsResponse);
        return jsJava.toAsyncObject(result);
    }

    /**
     * Delete an object from S3 where id is in
     * the format S3BucketType#keyRelative. Example of S3Enum#keyRelative is DYNAMIC#test-folder/data.
     *
     * @param id      - S3 default identifer
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Delete an object from S3 where id "
            + "is in the format S3BucketType#keyRelative",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "id",
                            description = "S3 default identifer")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsDeleteObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value deleteModeledObject(String id) {
        return deleteModeledObject(id, null);
    }

    /**
     * Creates or Replaces the modeled JSON object in Amazon S3 under the specified s3Type and keyRelative.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param data        - Data to upload
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Creates or Replaces an object to S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "data",
                            description = "Data to upload")
            },
            returnType = @JsReturnType(type = Promise.class, genericType = JsPutObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value upsertModeledObject(String s3Type, String keyRelative, TLJsonObject data) {
        return upsertModeledObject(s3Type, keyRelative, data, null);
    }

    /**
     * Creates or Replaces the modeled JSON object in Amazon S3 under the specified s3Type and keyRelative.
     *
     * @param s3Type      - S3 compartment type
     * @param keyRelative - Message specific suffix string to be appended to keyPrefix
     * @param data        - Data to upload
     * @param s3Options   - Specific S3Options about the object to be uploaded
     * @return An object containing the information returned by Amazon S3
     */
    @JsFunction(description = "Creates or Replaces an object to S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 compartment type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "data",
                            description = "Data to upload"),
                    @JsParameter(type = JsS3Options.class,
                            name = "s3Options",
                            description = "Specific S3Options about the object to be uploaded")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = JsPutObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value upsertModeledObject(String s3Type, String keyRelative, TLJsonObject data, TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        var result = delegate.upsertModeledObject(s3TypeEnum, keyRelative, data, JsS3Options.toS3Options(s3Options)
        ).map(JsPutObjectResponse::fromAwsResponse);
        return jsJava.toAsyncObject(result);
    }

    @JsFunction(description = "Creates or Replaces an object to S3",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "fileName",
                            description = "The name of the file without extension"),

                    @JsParameter(type = String.class,
                            name = "fileExtension",
                            description = "The file's extension, such as 'txt', 'jpg', etc."),

                    @JsParameter(type = String.class,
                            name = "mimeType",
                            description = "The MIME type of the file, such as 'text/plain', 'image/jpeg'"),

                    @JsParameter(type = String.class,
                            name = "s3FileReference",
                            description = "The reference to the file in the S3 bucket")
            },
            returnType = @JsReturnType(type = String.class,
                    description = "A stringified json of the RftFileAttachment class."))
    @HostAccess.Export
    String createFileAttachment(String fileName, String fileExtension, String mimeType, String s3FileReference) {
        RftFileAttachment fileAttachment = new RftFileAttachment();
        fileAttachment.setFileExtension(fileExtension);
        fileAttachment.setMimeType(mimeType);
        fileAttachment.getFileName();
        fileAttachment.setS3FileReference(s3FileReference);
        fileAttachment.setFileStatus(FileStatus.UPLOADED);
        return S3Utils.getStringifiedJson(fileAttachment);
    }
}
