package com.tracelink.dnp.sdk.context.worldview;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.worldview.rx.MemcachedClientRx;
import com.tracelink.dnp.sdk.context.worldview.rx.MemcachedClientRxImpl;
import io.reactivex.Observable;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;

import java.util.List;

import static com.tracelink.wvcache.rx.impl.MemCacheKey.MAX_KEY_STRING_LEN;

/**
 * A class encapsulating the cache invalidation logic.
 */
public class CacheInvalidator {
    public static final String CACHE_KEY_INVALIDATION_MSG = "Cache invalidation {}. Key : {}";
    public static final String CACHE_KEY_LOCK_MSG = "Cache lock {}. Key : {}";
    private final ContextLogger logger;

    protected CacheInvalidator(ContextLogger logger) {
        this.logger = logger;
    }

    public static CacheInvalidator newInstance(ContextLogger logger) {
        return new CacheInvalidator(logger);
    }

    /**
     * Invalidate a single cache entry using the supplied memcachedClient.
     *
     * @param memcachedClient the memcachedClient
     * @param key the key to invalidate
     * @return a Single of the Result
     */
    public Single<Result> invalidateOne(MemcachedClientRx memcachedClient, String key) {
        if (StringUtils.isEmpty(key) || key.length() > MAX_KEY_STRING_LEN) {
            return Single.just(Result.EMPTY);
        }

        return Single.just(CacheInvalidator.Result.newInstance(key))
                     .flatMap(
                             result -> ((MemcachedClientRxImpl)memcachedClient).lockAndDelete(key)
                                                      .toSingleDefault(result.setSuccess(true))
                                                      .onErrorReturn(result::setThrowable)
                     )
                     .onErrorResumeNext(t -> Single.just(Result.newInstance(key).setSuccess(false).setThrowable(t)))
                     .flatMap(result -> {
                         if (!result.isSuccess) {
                             logger.error("invalidation of cache key %s failed".format(result.effectiveKey),
                                          result.throwable);
                         } else {
                             logger.debug("cache invalidation of key {} succeeded", result.effectiveKey);
                         }
                         return Single.just(result);
                     });
    }

    /**
     * Invalidate a list of cache entries using the supplied memcachedClient.
     *
     * @param memcachedClientRx the memcachedClient
     * @param effectiveKeys the list of keys to invalidate
     * @return a Observable of the Results
     */
    public Observable<Result> invalidateMany(MemcachedClientRx memcachedClientRx, List<String> effectiveKeys) {
        return Observable.fromIterable(effectiveKeys)
                         .flatMapSingle(key -> invalidateOne(memcachedClientRx, key));
    }

    /**
     * To lock a single cache entry using the supplied {@link MemcachedClientRx}
     *
     * @param memcachedClientRx Memcached Rx Client
     * @param key               Cache key to be locked
     * @return {@link Single} of the {@link Result}
     */
    public Single<Result> lockKey(MemcachedClientRx memcachedClientRx, String key) {
        if (StringUtils.isEmpty(key) || key.length() > MAX_KEY_STRING_LEN) {
            return Single.just(Result.EMPTY);
        }

        return Single.just(CacheInvalidator.Result.newInstance(key))
                .flatMap(result -> ((MemcachedClientRxImpl) memcachedClientRx).lock(key)
                        .toSingleDefault(result.setSuccess(true))
                        .onErrorReturn(result::setThrowable))
                .onErrorResumeNext(t -> Single.just(Result.newInstance(key).setSuccess(false).setThrowable(t)))
                .doOnSuccess(result -> {
                    if (!result.isSuccess) {
                        logger.error(CACHE_KEY_LOCK_MSG, result.getSuccess(), result.effectiveKey,
                                result.throwable);
                    } else {
                        logger.debug(CACHE_KEY_LOCK_MSG, result.getSuccess(), result.effectiveKey);
                    }
                });
    }

    /**
     * To lock a single cache entry using the supplied {@link MemcachedClientRx}
     *
     * @param memcachedClientRx Memcached Rx Client
     * @param key               Cache key to be marked as dirty (lock)
     * @param expiryTime        expiry time for cache lock
     * @return {@link Single} of the {@link Result}
     */
    public Single<Result> lockKey(MemcachedClientRx memcachedClientRx, String key, int expiryTime) {
        if (StringUtils.isEmpty(key) || key.length() > MAX_KEY_STRING_LEN) {
            return Single.just(Result.EMPTY);
        }

        return Single.just(CacheInvalidator.Result.newInstance(key))
                .flatMap(result -> ((MemcachedClientRxImpl) memcachedClientRx).lock(key, expiryTime)
                        .toSingleDefault(result.setSuccess(true))
                        .onErrorReturn(result::setThrowable))
                .onErrorResumeNext(t -> Single.just(Result.newInstance(key).setSuccess(false).setThrowable(t)))
                .flatMap(result -> {
                    if (!result.isSuccess) {
                        logger.error(CACHE_KEY_LOCK_MSG, result.getSuccess(), result.effectiveKey,
                                result.throwable);
                    } else {
                        logger.debug(CACHE_KEY_LOCK_MSG, result.getSuccess(), result.effectiveKey);
                    }
                    return Single.just(result);
                });
    }

    /**
     * To lock set of cache entries using the supplied {@link MemcachedClientRx}
     *
     * @param memcachedClientRx Memcached Rx Client
     * @param effectiveKeys     Cache keys to be locked
     * @return {@link Observable} of the {@link Result}
     */
    public Observable<Result> lockKeys(MemcachedClientRx memcachedClientRx, List<String> effectiveKeys) {
        return Observable.fromIterable(effectiveKeys)
                .flatMapSingle(key -> lockKey(memcachedClientRx, key));
    }


    /**
     * To lock set of cache entries using the supplied {@link MemcachedClientRx}
     *
     * @param memcachedClientRx Memcached Rx Client
     * @param effectiveKeys     Cache keys to be marked as dirty (lock)
     * @param expiryTime    cache lock expiry time
     * @return {@link Observable} of the {@link Result}
     */
    public Observable<Result> lockKeys(MemcachedClientRx memcachedClientRx, List<String> effectiveKeys,
                                          int expiryTime) {
        return Observable.fromIterable(effectiveKeys)
                .flatMapSingle(key -> lockKey(memcachedClientRx, key, expiryTime));
    }

    /**
     * To invalidate (delete) a single cache entry using the supplied {@link MemcachedClientRx}
     *
     * @param memcachedClientRx Memcached Rx Client
     * @param key               Cache key to be invalidated (delete)
     * @return {@link Single} of the {@link Result}
     */
    public Single<Result> invalidateKey(MemcachedClientRx memcachedClientRx, String key) {
        if (StringUtils.isEmpty(key) || key.length() > MAX_KEY_STRING_LEN) {
            return Single.just(Result.EMPTY);
        }

        return Single.just(CacheInvalidator.Result.newInstance(key))
                .flatMap(result -> memcachedClientRx.delete(key)
                        .toSingleDefault(result.setSuccess(true))
                        .onErrorReturn(result::setThrowable))
                .onErrorResumeNext(t -> Single.just(Result.newInstance(key).setSuccess(false).setThrowable(t)))
                .doOnSuccess(result -> {
                    if (!result.isSuccess) {
                        logger.error(CACHE_KEY_INVALIDATION_MSG, result.getSuccess(), result.effectiveKey,
                                result.throwable);
                    } else {
                        logger.debug(CACHE_KEY_INVALIDATION_MSG, result.getSuccess(), result.effectiveKey);
                    }
                });
    }

    /**
     * To invalidate (delete) a set of cache entries using the supplied {@link MemcachedClientRx}
     *
     * @param memcachedClientRx Memcached Rx Client
     * @param effectiveKeys     Cache keys to be invalidated (delete)
     * @return {@link Observable} of the {@link Result}
     */
    public Observable<Result> invalidateKeys(MemcachedClientRx memcachedClientRx, List<String> effectiveKeys) {
        return Observable.fromIterable(effectiveKeys)
                .flatMapSingle(key -> invalidateKey(memcachedClientRx, key));
    }

    /**
     * The result of invalidating a single document from the cache.
     * An instance in which isEmpty()==true is used to represent docs intentionally not invalidated - usually
     * because the effectiveKey could not be determined (eg. when a docs is being added for which there is no key yet)
     */
    public static class Result {
        public static final Result EMPTY = new Result();
        private String effectiveKey;
        private String json;
        private Boolean isSuccess = false;
        private Throwable throwable;

        private Result() {}

        private Result(String effectiveKey) {
            this.effectiveKey = effectiveKey;
        }

        public static Result newInstance(String effectiveKey) {
            return new Result(effectiveKey);
        }

        public boolean isEmpty() {
            return this == EMPTY;
        }

        public String getEffectiveKey() {
            return effectiveKey;
        }

        public String getJson() {
            return json;
        }

        public Result setJson(String json) {
            this.json = json;
            return this;
        }

        public Boolean getSuccess() {
            return isSuccess;
        }

        public Result setSuccess(Boolean success) {
            isSuccess = success;
            return this;
        }

        public Throwable getThrowable() {
            return throwable;
        }

        /**
         * Sets the throwable on this result
         *
         * @param throwable the throwable
         * @return this instance
         */
        public Result setThrowable(Throwable throwable) {
            this.isSuccess = false;
            this.throwable = throwable;
            return this;
        }
    }

}
