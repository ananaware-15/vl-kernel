package com.tracelink.dnp.sdk.context.worldview.js.tls3;

import com.tracelink.dnp.api.context.worldview.elasticsearch.ESIndexTypeEnum;
import com.tracelink.dnp.api.context.worldview.rx.TLS3ClientRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.context.worldview.js.s3.JsPutObjectResponse;
import com.tracelink.dnp.sdk.context.worldview.js.s3.JsS3Options;
import com.tracelink.dnp.sdk.context.worldview.js.s3.JsS3Type;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.js.Promise;
import io.vertx.core.json.JsonObject;
import org.graalvm.polyglot.HostAccess;
import org.graalvm.polyglot.Value;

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
     * @param s3Type                S3 compartment type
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
                            description = "S3 compartment type"),
                    @JsParameter(type = JsS3Type.class,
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
                    genericType = JsPutObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value upsert(String s3Type, String indexType,
                        String keyRelative, JsonObject data, TLJsonObject s3Options) {
        S3TypeEnum s3TypeEnum = JsS3Type.convert(s3Type);
        ESIndexTypeEnum enumIndexType = JsS3Type.convertStringIndexValueToEnum(indexType);
        //usharma make .map(JsPutObjectResponse::fromAwsResponse); to output from AWS
        // is transformed to tracelink to keep in sync with S3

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
     * @param s3Type                S3 compartment type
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
                            description = "S3 compartment type"),
                    @JsParameter(type = JsS3Type.class,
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
                    genericType = JsPutObjectResponse.class,
                    description = "An object containing the information returned by Amazon S3"))
    @HostAccess.Export
    public Value upsert(String s3Type, String indexType,
                        String keyRelative, JsonObject data) {
        return upsert(s3Type, indexType, keyRelative, data, null);
    }

}