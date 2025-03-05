package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.wvcache.WVCacheCompartment;
import com.tracelink.wvcache.prefix.WVCachePrefixManager;
import com.tracelink.wvcache.wvcache.MemcachedClientDelegate;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.collections4.CollectionUtils;

import java.util.Collections;
import java.util.List;
import java.util.stream.Collectors;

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

    /**
     * get the compartment prefix for the compartment specified.
     *
     * @param logger the logger to use
     * @param compartment the compartment to reload
     * @param delegates the list of MemcachedClientDelegates to notify of reload
     * @param reloadAndGet boolean flag true meaning reload before getting the prefix
     * @return the list of MemcachedClientDelegates prefixes
     */
    public static Single<List<String>> getCompartmentPrefix(ContextLogger logger, WVCacheCompartment compartment,
                                            List<MemcachedClientDelegate> delegates, boolean reloadAndGet) {
        if (CollectionUtils.isEmpty(delegates)) {
            logger.info("0 memcachedDelegates found");
            return Single.just(Collections.EMPTY_LIST);
        }
        var memcachedClientDelegates = delegates.stream()
                .filter(mcd -> mcd.getWVCacheCompartment().equals(compartment))
                .map(mcd -> {
                    if (reloadAndGet) {
                        mcd.setReloadCachePrefix(true);
                    }
                    return mcd;
                })
                .collect(Collectors.toList());
        if (CollectionUtils.isEmpty(memcachedClientDelegates)) {
            logger.info("getCachePrefix: 0 matching memcachedDelegates found");
            return Single.just(Collections.EMPTY_LIST);
        }
        return Observable.fromIterable(memcachedClientDelegates)
                .flatMapSingle(mcd -> mcd.reInitialize(logger))
                .toList();
    }
}
