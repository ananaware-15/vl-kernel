package com.tracelink.dnp.sdk.models.js;

import com.tracelink.dnp.api.context.cache.CacheExpirationPolicy;
import com.tracelink.dnp.polyglot.docs.annotations.JsEnum;
import com.tracelink.dnp.polyglot.docs.annotations.JsEnumValue;
import com.tracelink.dnp.utils.functional.Try;

import java.util.Arrays;

@JsEnum(displayName = "CacheExpirationPolicy",
        description = "type of time based policies to evict cache entry",
        values = {
                @JsEnumValue(name = "TIME_AFTER_LAST_ACCESS", value = "TIME_AFTER_LAST_ACCESS"),
                @JsEnumValue(name = "TIME_AFTER_LAST_WRITE", value = "TIME_AFTER_LAST_WRITE")
        })
public class JsCacheExpirationPolicy {

    private static final String TYPE_FAIL_FORMAT = "Invalid CacheExpirationPolicy '%s', expecting one of "
            + Arrays.toString(CacheExpirationPolicy.values());

    /**
     * Convert from String to CacheExpirationPolicy.
     *
     * @param cacheExpirationPolicy - User input
     * @return CacheExpirationPolicy
     */
    public static CacheExpirationPolicy convert(String cacheExpirationPolicy) {
        return Try.ofNullable(cacheExpirationPolicy)
                .map(String::toUpperCase)
                .map(CacheExpirationPolicy::valueOf)
                .orElseThrow(ex ->
                        new IllegalArgumentException(String.format(TYPE_FAIL_FORMAT, cacheExpirationPolicy)));
    }
}
