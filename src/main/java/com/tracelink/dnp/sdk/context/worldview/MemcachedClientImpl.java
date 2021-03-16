package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.MemcachedClient;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.rx.BaseMemcachedClient;
import com.tracelink.dnp.sdk.context.worldview.rx.MemcachedClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.utils.schema.SchemaValidator;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;

import java.util.Map;
import java.util.Set;

/**
 * A non-rx wrapper around the supplied MemcachedClientRx impl
 */
public class MemcachedClientImpl extends BaseMemcachedClient implements MemcachedClient {
    MemcachedClientRx memcachedClientRx;

    /*
     * private constructor
     */
    private MemcachedClientImpl(ContextLogger logger,
                                  MemcachedClientDelegate delegate,
                                  DnpHeaderData dnpHeaderData,
                                  SchemaValidator schemaValidator,
                                  WvAccessControls wvAccessControls) {
        super(logger, delegate, dnpHeaderData, schemaValidator, wvAccessControls, null);
        MemcachedClientRxImpl rx = MemcachedClientRxImpl.getMemcacheClientRx(logger,
                delegate,
                dnpHeaderData,
                schemaValidator,
                wvAccessControls);
        this.memcachedClientRx = rx;
    }

    /*
     * creates a new MemcachedClientImpl that delegates all calls
     * to a MemcachedClientRxImpl with blockingGet() to un-async them.
     *
     * @param logger the logger
     * @param delegate the memcachedClientDelegate
     * @param dnpHeaderData dnpHeaderData to use for access control
     * @param schemaValidator the schemaValidator to use
     * @param wvAccessControls access control util
     * @return the MemcachedClientImpl
     */
    public static MemcachedClientImpl getMemcacheClient(ContextLogger logger,
                                                            MemcachedClientDelegate delegate,
                                                            DnpHeaderData dnpHeaderData,
                                                            SchemaValidator schemaValidator,
                                                            WvAccessControls wvAccessControls) {
        return new MemcachedClientImpl(logger, delegate, dnpHeaderData, schemaValidator, wvAccessControls);
    }

    /**
     * Returns the underlying Rx impl
     *
     * @return the underlying Rx impl
     */
    public MemcachedClientRx getRx() {
        return memcachedClientRx;
    }

    @Override
    public Try<String> get(String key) {
        return Try.of(() -> memcachedClientRx.get(key).blockingGet());
    }

    @Override
    public Try<Map<String, String>> get(Set<String> keys) {
        return Try.of(() -> memcachedClientRx.get(keys).blockingGet());
    }

    @Override
    public Try<Boolean> set(String key, String val) {
        return Try.of(() -> memcachedClientRx.set(key, val).blockingGet());
    }

    @Override
    public Try<Void> delete(String key) {
        return Try.run(() -> memcachedClientRx.delete(key).blockingAwait());
    }

    @Override
    public Try<Void> delete(Set<String> keys) {
        return Try.run(() -> memcachedClientRx.delete(keys).blockingAwait());
    }
}
