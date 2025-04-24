package com.tracelink.dnp.sdk.context.worldview.js.tls3;

import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.rx.TLS3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.s3.rftFileAttachment.RftVersionedFileAttachment;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.context.worldview.tls3.result.WriteResult;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.context.worldview.js.elasticsearch.JsESIndexType;
import com.tracelink.dnp.sdk.context.worldview.js.s3.JsPutObjectResponse;
import com.tracelink.dnp.sdk.context.worldview.js.s3.JsS3Options;
import com.tracelink.dnp.sdk.context.worldview.js.s3.JsS3Type;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.js.Promise;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

import java.util.List;

/**
 * This class is used to create TLS3 client for js applications.
 */
public class TLS3ClientJs {

    private final TLS3ClientRx tls3ClientRx;
    private final PolyglotInterop jsJava;

    /**
     * Initializes the TLS3 javascript client.
     * @param tls3ClientRx  The Rx tls3 client.
     * @param jsJava        The javascript promise transformer.
     */
    public TLS3ClientJs(TLS3ClientRx tls3ClientRx, PolyglotInterop jsJava) {
        this.tls3ClientRx = tls3ClientRx;
        this.jsJava = jsJava;
    }

    /**
     * Creates or Replaces the modeled JSON object in Amazon S3 and
     * Opensearch. For S3 the data is inserted into specified s3TypeEnum
     * and keyRelative while for Opensearch data is inserted in indexType
     *
     * @param s3Type                S3 bucket type
     * @param indexType             type of index. Possible values are WRITE_ONCE for non-changing data and
     *                              MUTABLE for updatable data
     * @param keyRelative           message specific suffix string to be appended to keyPrefix
     * @param data                  The input object containing both metadata and data
     *                              to be uploaded to Amazon S3 and Opensearch
     * @param s3Options             The {@link S3Options} object built using the {@link S3Options.Builder}
     *                              containing optional information
     * @return WriteResult   response contains result information from Opensearch and S3
     */
    @JsFunction(description = "Creates or Replaces an object to S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 bucket type"),
                    @JsParameter(type = JsESIndexType.class,
                            name = "indexType",
                            description = "OS index type"),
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
                    genericType = WriteResult.class,
                    description = "An object containing the information returned by upsert api"))
    @HostAccess.Export
    public Value upsert(String s3Type, String indexType,
                        String keyRelative, JsonObject data, TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        ESIndexTypeEnum enumIndexType = JsESIndexType.convert(indexType);

        var result = tls3ClientRx.upsert(
                s3TypeEnum,
                enumIndexType,
                keyRelative,
                com.tracelink.dnp.utils.parser.JsonObject.of(data.getMap()),
                JsS3Options.toS3Options(s3Options)
        );
        return jsJava.toAsyncObject(result);
    }

    /**
     * Creates or Replaces the modeled JSON object in Amazon S3 and
     * Opensearch. For S3 the data is inserted into specified s3TypeEnum
     * and keyRelative while for Opensearch data is inserted in indexType
     *
     * @param s3Type                S3 bucket type
     * @param indexType             type of index. Possible values are WRITE_ONCE for non-changing data and
     *                              MUTABLE for updatable data
     * @param keyRelative           message specific suffix string to be appended to keyPrefix
     * @param data                  The input object containing both metadata and data
     *                              to be uploaded to Amazon S3 and Opensearch
     * @return WriteResult   response contains result information from Opensearch and S3
     */
    @JsFunction(description = "Creates or Replaces an object to S3",
            parameters = {
                    @JsParameter(type = JsS3Type.class,
                            name = "s3Type",
                            description = "S3 bucket type"),
                    @JsParameter(type = JsESIndexType.class,
                            name = "indexType",
                            description = "OS index type"),
                    @JsParameter(type = String.class,
                            name = "keyRelative",
                            description = "Message specific suffix string to be appended to keyPrefix"),
                    @JsParameter(type = GenericTLObject.class,
                            name = "data",
                            description = "Data to upload")
            },
            returnType = @JsReturnType(type = Promise.class,
                    genericType = WriteResult.class,
                    description = "An object containing the information returned by upsert api"))
    @HostAccess.Export
    public Value upsert(String s3Type, String indexType,
                        String keyRelative, JsonObject data) {
        return upsert(s3Type, indexType, keyRelative, data, null);
    }

    /**
     * Creates a versioned file attachment object and returns its JSON representation as a string.
     *
     * @param fileName          The name of the file to be attached.
     * @param fileExtension     The extension of the file (e.g., "txt", "pdf", "jpg").
     * @param mimeType          The MIME type of the file (e.g., "text/plain", "application/pdf", "image/jpeg").
     * @param s3FileReference   The reference (path or key) to the file in S3 storage.
     * @param version           The version number of the file.
     * @param uploadedDateTime  The timestamp (in milliseconds since epoch) when the file was uploaded.
     * @param uploadedByUser    The identifier (e.g., user email) of the user who uploaded the file.
     * @param priorVersions     A list of prior {@code RftVersionedFileAttachment} objects representing earlier versions
     *                          of the file, if any.
     * @return                  A {@link Single} emitting the JSON string representation of the created
     *                          {@code RftVersionedFileAttachment} object.
     */
    @JsFunction(
            description = "Creates a versioned file attachment object and returns its JSON representation as a string.",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "fileName",
                            description = "The name of the file without extension."
                    ),
                    @JsParameter(
                            type = String.class,
                            name = "fileExtension",
                            description = "The file's extension, such as 'txt', 'jpg', etc."
                    ),
                    @JsParameter(
                            type = String.class,
                            name = "mimeType",
                            description = "The MIME type of the file, such as 'text/plain', 'image/jpeg'."
                    ),
                    @JsParameter(
                            type = String.class,
                            name = "s3FileReference",
                            description = "The reference to the file in the S3 bucket."
                    ),
                    @JsParameter(
                            type = Integer.class,
                            name = "version",
                            description = "The version number of the file."
                    ),
                    @JsParameter(
                            type = Long.class,
                            name = "uploadedDateTime",
                            description = "The timestamp (in milliseconds since epoch) when the file was uploaded."
                    ),
                    @JsParameter(
                            type = String.class,
                            name = "uploadedByUser",
                            description = "The identifier (e.g., username or user ID) of the user who uploaded the "
                                    + "file."
                    ),
                    @JsParameter(
                            type = List.class,
                            name = "priorVersions",
                            description = "List of previous RftVersionedFileAttachment objects representing earlier"
                                    + " versions of the file."
                    )
            },
            returnType = @JsReturnType(
                    type = String.class,
                    genericType = String.class,
                    description = "A JSON string representing the created RftVersionedFileAttachment object."
            ))
    @HostAccess.Export
    public Single<String> createFileAttachmentJson(String fileName, String fileExtension, String mimeType,
                                                   String s3FileReference, Integer version, Long uploadedDateTime,
                                                   String uploadedByUser,
                                                   List<RftVersionedFileAttachment> priorVersions) {
        return tls3ClientRx.createVersionedFileAttachmentJson(
                fileName, fileExtension, mimeType, s3FileReference, version, uploadedDateTime, uploadedByUser,
                priorVersions
        );
    }


}