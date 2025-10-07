package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.worldview.MemcachedClient;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.DnpHeaderData;
import com.tracelink.dnp.sdk.context.worldview.rx.BaseMemcachedClient;
import com.tracelink.dnp.sdk.context.worldview.rx.MemcachedClientRxImpl;
import com.tracelink.dnp.sdk.context.worldview.utils.WvAccessControls;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.wv.utils.common.schema.ClientSchemaManager;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;

import java.util.Map;
import java.util.Set;

/**
 * A non-rx wrapper around the supplied MemcachedClientRx impl
 */
public class MemcachedClientImpl extends BaseMemcachedClient implements MemcachedClient {
    MemcachedClientRx memcachedClientRx;

    /**
     * private constructor
     */
    private MemcachedClientImpl(ContextLogger logger,
                                ModuleContext moduleContext,
                                MemcachedClientDelegate delegate,
                                DnpHeaderData dnpHeaderData,
                                ClientSchemaManager clientSchemaManager,
                                WvAccessControls wvAccessControls,
                                SolutionClient solutionClient) {
        super(logger, delegate, dnpHeaderData, clientSchemaManager, wvAccessControls, null, solutionClient);
        this.memcachedClientRx = MemcachedClientRxImpl.getMemcacheClientRx(
                logger,
                moduleContext,
                delegate,
                dnpHeaderData,
                clientSchemaManager,
                wvAccessControls,
                solutionClient);
    }

    /**
     * creates a new MemcachedClientImpl that delegates all calls
     * to a MemcachedClientRxImpl with blockingGet() to un-async them.
     *
     * @param logger the logger
     * @param moduleContext module context
     * @param delegate the memcachedClientDelegate
     * @param dnpHeaderData dnpHeaderData to use for access control
     * @param clientSchemaManager the clientSchemaManager to use
     * @param wvAccessControls access control util
     * @param solutionClient the solutionClient
     * @return the MemcachedClientImpl
     */
    public static MemcachedClientImpl getMemcacheClient(ContextLogger logger,
                                                        ModuleContext moduleContext,
                                                        MemcachedClientDelegate delegate,
                                                        DnpHeaderData dnpHeaderData,
                                                        ClientSchemaManager clientSchemaManager,
                                                        WvAccessControls wvAccessControls,
                                                        SolutionClient solutionClient) {
        return new MemcachedClientImpl(
                logger,
                moduleContext,
                delegate,
                dnpHeaderData,
                clientSchemaManager,
                wvAccessControls,
                solutionClient);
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
        return ScheduledRxUtils.tryFromSingle(memcachedClientRx.get(key).toSingle());
    }

    @Override
    public Try<Map<String, String>> get(Set<String> keys) {
        return ScheduledRxUtils.tryFromSingle(memcachedClientRx.get(keys));
    }

    @Override
    public Try<Boolean> set(String key, int expirationInSeconds, String val) {
        return ScheduledRxUtils.tryFromSingle(memcachedClientRx.set(key, expirationInSeconds, val));
    }

    @Override
    public Try<Void> delete(String key) {
        return ScheduledRxUtils.tryFromCompletable(memcachedClientRx.delete(key));
    }

    @Override
    public Try<Void> delete(Set<String> keys) {
        return ScheduledRxUtils.tryFromCompletable(memcachedClientRx.delete(keys));
    }
}
