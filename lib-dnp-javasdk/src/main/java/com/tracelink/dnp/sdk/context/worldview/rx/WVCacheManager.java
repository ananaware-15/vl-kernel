package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.wvcache.CacheException;
import com.tracelink.wvcache.WVCacheCompartment;
import com.tracelink.wvcache.prefix.WVCachePrefixManager;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.reactivex.Single;

import java.util.List;

public class WVCacheManager {

    /**
     * resets the compartment prefix for the compartment specified.
     *
     * @param logger the logger to use
     * @param compartment the compartment to reset
     * @param delegates the list of MemcachedClientDelegates to notify of reset
     * @return the number of MemcachedClientDelegates notified for reset.
     */
    public static Single<Long> resetCompartmentPrefix(ContextLogger logger,
                                                      WVCacheCompartment compartment,
                                                      List<MemcachedClientDelegate> delegates) {
        if (delegates.isEmpty()) {
            logger.info("resetPrefix: 0 memcachedDelegates found");
            return Single.just(0L);
        }

        return Single.just(compartment)
            .flatMap(cpt -> {
                logger.info("resetPrefix: resetting for {}", compartment);
                return WVCachePrefixManager.getInstance().resetCompartmentPrefix(compartment, logger)
                        .doOnError(t -> logger.error("resetPrefix: error", t))
                        .doOnSuccess(p -> logger.info("resetPrefix: old:{} --> new:{}", p.getLeft(), p.getRight()));
            }).flatMap(s -> Single.fromCallable(() -> {
                long numNotified = 0;
                for (MemcachedClientDelegate mcd: delegates) {
                    if (mcd.getWVCacheCompartment().equals(compartment)) {
                        mcd.setReloadCachePrefix(true);
                        numNotified++;
                    }
                }
                return numNotified;
            }));
    }
}
