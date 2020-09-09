package com.tracelink.dnp.sdk.context.worldview.js;

import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.js.JsPromisify;
import com.tracelink.dnp.sdk.context.worldview.js.s3.S3ClientJs;
import com.tracelink.dnp.sdk.context.worldview.js.tldb.TLDBClientJs;
import org.graalvm.polyglot.HostAccess;

/**
 * Worldview client for js.
 */
public class WorldviewClientJs {
    private final TLDBClientJs tldbClient;
    private final S3ClientJs s3Client;

    /**
     * Constructor for worldview js client.
     *
     * @param worldview   - The Rx worldview client instance.
     * @param jsPromisify - The javascript promise transformer.
     */
    public WorldviewClientJs(WorldviewClientRx worldview, JsPromisify jsPromisify) {
        this.tldbClient = new TLDBClientJs(worldview.tldb(), jsPromisify);
        this.s3Client = new S3ClientJs(worldview.s3(), jsPromisify);
    }

    /**
     * The TLDB client.
     *
     * @return TLDB client instance
     */
    @JsFunction(description = "The TLDB client.",
            parameters = {},
            returnType = @JsReturnType(
                    type = TLDBClientJs.class,
                    description = "The TraceLink database client instance."))
    @HostAccess.Export
    public TLDBClientJs tldb() {
        return tldbClient;
    }

    /**
     * The S3 client.
     *
     * @return S3 client instance
     */
    @JsFunction(description = "The S3 client.",
            parameters = {},
            returnType = @JsReturnType(type = TLDBClientJs.class, description = "The S3 client instance."))
    @HostAccess.Export
    public S3ClientJs s3() {
        return s3Client;
    }
}
