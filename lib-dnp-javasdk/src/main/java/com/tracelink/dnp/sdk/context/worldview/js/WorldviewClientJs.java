package com.tracelink.dnp.sdk.context.worldview.js;

import com.tracelink.dnp.api.context.worldview.rx.WorldviewClientRx;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.context.worldview.js.cache.MemcachedClientJs;
import com.tracelink.dnp.sdk.context.worldview.js.extensible.ExtensibleClientJs;
import com.tracelink.dnp.sdk.context.worldview.js.elasticsearch.ElasticsearchClientJs;
import com.tracelink.dnp.sdk.context.worldview.js.s3.S3ClientJs;
import com.tracelink.dnp.sdk.context.worldview.js.tldb.TLDBClientJs;
import com.tracelink.dnp.sdk.context.worldview.js.tls3.TLS3ClientJs;
import org.graalvm.polyglot.HostAccess;

/**
 * Worldview client for js.
 */
public class WorldviewClientJs {
    private final WorldviewClientRx worldview;
    private final PolyglotInterop jsJava;
    private final TLDBClientJs tldbClient;
    private final S3ClientJs s3Client;
    private final MemcachedClientJs memcachedClient;
    private final ElasticsearchClientJs elasticsearchClient;
    private final TLS3ClientJs tls3ClientJs;

    /**
     * Constructor for worldview js client.
     *
     * @param worldview   - The Rx worldview client instance.
     * @param jsJava - The javascript promise transformer.
     */
    public WorldviewClientJs(WorldviewClientRx worldview, PolyglotInterop jsJava) {
        this.worldview = worldview;
        this.jsJava = jsJava;
        this.tldbClient = new TLDBClientJs(worldview.tldb(), jsJava);
        this.s3Client = new S3ClientJs(worldview.s3(), jsJava);
        this.memcachedClient = new MemcachedClientJs(worldview.memcached(), jsJava);
        this.elasticsearchClient = new ElasticsearchClientJs((worldview.elasticsearch()), jsJava);
        this.tls3ClientJs = new TLS3ClientJs((worldview.tls3()), jsJava);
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
            returnType = @JsReturnType(type = S3ClientJs.class, description = "The S3 client instance."))
    @HostAccess.Export
    public S3ClientJs s3() {
        return s3Client;
    }

    /**
     * The Memcached client.
     *
     * @return Memcached client instance
     */
    @JsFunction(description = "The Memcached client.",
            parameters = {},
            returnType = @JsReturnType(type = MemcachedClientJs.class, description = "The Memcached client instance."))
    @HostAccess.Export
    public MemcachedClientJs memcached() {
        return memcachedClient;
    }

    /**
     * The Elasticsearch client.
     *
     * @return Elasticsearch client instance
     */
    @JsFunction(description = "The Elasticsearch client.",
            parameters = {},
            returnType = @JsReturnType(
                    type = ElasticsearchClientJs.class,
                    description = "The Elasticsearch client instance."))
    @HostAccess.Export
    public ElasticsearchClientJs elasticsearch() {
        return elasticsearchClient;
    }

    /**
     * The Elasticsearch client.
     *
     * @return Elasticsearch client instance
     */
    @JsFunction(description = "The TLS3 client.",
            parameters = {},
            returnType = @JsReturnType(
                    type = TLS3ClientJs.class,
                    description = "The TLS3 client instance."))
    @HostAccess.Export
    public TLS3ClientJs tls3() {
        return tls3ClientJs;
    }

    /**
     * Gets the extensible client for the provided type.
     *
     * @param type the extensible client type
     * @return the extensible client instance
     */
    @JsFunction(description = "The extensible client for the provided type.",
            parameters = {
                    @JsParameter(type = String.class, name = "type",
                            description = "The extensible client type.")
            },
            returnType = @JsReturnType(
                    type = ExtensibleClientJs.class,
                    description = "The extensible client instance."))
    @HostAccess.Export
    public ExtensibleClientJs extensible(String type) {
        return new ExtensibleClientJs(worldview.extensible(type), jsJava);
    }
}
