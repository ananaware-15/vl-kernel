package com.tracelink.dnp.sdk.models.js;

import com.tracelink.dnp.polyglot.docs.annotations.JsEnum;
import com.tracelink.dnp.polyglot.docs.annotations.JsEnumValue;
import com.tracelink.dnp.utils.functional.Try;

import java.util.Arrays;
import java.util.concurrent.TimeUnit;

@JsEnum(displayName = "TimeUnit",
        description = "time durations at a given unit of granularity",
        values = {
                @JsEnumValue(name = "NANOSECONDS", value = "NANOSECONDS"),
                @JsEnumValue(name = "MICROSECONDS", value = "MICROSECONDS"),
                @JsEnumValue(name = "MILLISECONDS", value = "MILLISECONDS"),
                @JsEnumValue(name = "SECONDS", value = "SECONDS"),
                @JsEnumValue(name = "MINUTES", value = "MINUTES"),
                @JsEnumValue(name = "HOURS", value = "HOURS"),
                @JsEnumValue(name = "DAYS", value = "DAYS")
        })
public class JsTimeUnit {

    private static final String TYPE_FAIL_FORMAT = "Invalid TimeUnit '%s', expecting one of "
            + Arrays.toString(TimeUnit.values());

    /**
     * Convert from String to TimeUnit.
     *
     * @param timeUnit - User input
     * @return TimeUnit
     */
    public static TimeUnit convert(String timeUnit) {
        return Try.ofNullable(timeUnit)
                .map(String::toUpperCase)
                .map(TimeUnit::valueOf)
                .orElseThrow(ex -> new IllegalArgumentException(String.format(TYPE_FAIL_FORMAT, timeUnit)));
    }
}
