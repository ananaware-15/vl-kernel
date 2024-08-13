package com.tracelink.dnp.sdk.context.synchronize.js;

import com.tracelink.dnp.api.context.synchronize.LeaderElectClient;
import com.tracelink.dnp.api.context.synchronize.Uniqueness;
import com.tracelink.dnp.api.context.synchronize.rx.LockClientRx;
import com.tracelink.dnp.api.context.synchronize.rx.SynchronizationClientRx;
import com.tracelink.dnp.polyglot.PolyglotContext;
import com.tracelink.dnp.polyglot.PolyglotInterop;
import com.tracelink.dnp.refcount.ReferenceCountedEnvelope;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsEnum;
import com.tracelink.dnp.polyglot.docs.annotations.JsEnumValue;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.utils.functional.Try;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.HostAccess;

import java.util.Arrays;
import java.util.EnumSet;
import java.util.Set;
import java.util.stream.Collectors;

@JsClass(displayName = "SynchronizationClient")
public class SynchronizationClientJs {

    private final SynchronizationClientRx delegate;
    private final PolyglotInterop interop;
    private ReferenceCountedEnvelope<? extends PolyglotContext> contextRef;

    public SynchronizationClientJs(SynchronizationClientRx delegate, PolyglotInterop interop) {
        this.delegate = delegate;
        this.interop = interop;
    }

    public void init(ReferenceCountedEnvelope<? extends PolyglotContext> contextRef) {
        this.contextRef = contextRef;
    }

    /**
     * Get the leader elect client by name and uniqueness.
     *
     * @param leaderName       - Leader name
     * @param leaderUniqueness - Leader uniqueness
     * @return LeaderElectClient
     */
    @JsFunction(description = "Get the leader elect client",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "leaderName",
                            description = "Leader name"),
                    @JsParameter(type = JsUniqueness.class,
                            isArray = true,
                            name = "leaderUniqueness",
                            description = "Leader uniqueness")
            },
            returnType = @JsReturnType(type = LeaderElectClientJs.class,
                    description = "Leader Election client"))
    @HostAccess.Export
    public LeaderElectClient leader(String leaderName, String... leaderUniqueness) {
        EnumSet<Uniqueness> uniqueness = convertUniqueness(leaderUniqueness);
        LeaderElectClient client = delegate.leader(leaderName, uniqueness);
        return new LeaderElectClientJs(client, contextRef);
    }

    /**
     * Get the lock client by name and uniqueness.
     *
     * @param lockName       - Lock name
     * @param lockUniqueness - Lock uniqueness
     * @return LockClientJs
     */
    @JsFunction(description = "Get the lock client",
            parameters = {
                    @JsParameter(type = String.class,
                            name = "lockName",
                            description = "Lock name"),
                    @JsParameter(type = JsUniqueness.class,
                            isArray = true,
                            name = "lockUniqueness",
                            description = "Lock uniqueness")
            },
            returnType = @JsReturnType(type = LockClientJs.class,
                    description = "Lock client"))
    @HostAccess.Export
    public LockClientJs lock(String lockName, String... lockUniqueness) {
        EnumSet<Uniqueness> uniqueness = convertUniqueness(lockUniqueness);
        LockClientRx client = delegate.lock(lockName, uniqueness);
        return new LockClientJs(client, interop);
    }

    private EnumSet<Uniqueness> convertUniqueness(String... uniquenessStr) {
        EnumSet<Uniqueness> uniqueness;
        if (uniquenessStr == null || uniquenessStr.length == 0) {
            uniqueness = EnumSet.allOf(Uniqueness.class);
        } else if (uniquenessStr.length == 1 && StringUtils.equalsIgnoreCase(uniquenessStr[0], "NONE")) {
            uniqueness = EnumSet.noneOf(Uniqueness.class);
        } else {
            Set<Uniqueness> uniquenessSet = Arrays.stream(uniquenessStr)
                    .filter(StringUtils::isNotBlank)
                    .map(String::trim)
                    .map(String::toUpperCase)
                    .filter(str -> !str.equals("NONE"))
                    .map(JsUniqueness::convert)
                    .collect(Collectors.toSet());
            uniqueness = EnumSet.copyOf(uniquenessSet);
        }
        return uniqueness;
    }

    @JsEnum(displayName = "Uniqueness",
            description = "Uniqueness",
            values = {
                    @JsEnumValue(name = "MODULE", value = "MODULE"),
                    @JsEnumValue(name = "VERSION", value = "VERSION"),
                    @JsEnumValue(name = "MANIFEST", value = "MANIFEST"),
                    @JsEnumValue(name = "NONE", value = "NONE")
            })
    private static class JsUniqueness {
        private static final String FAIL_FORMAT = "Invalid Uniqueness '%s', expecting one of "
                + Arrays.toString(Uniqueness.values());

        static Uniqueness convert(String leaderUniqueness) {
            return Try.ofNullable(leaderUniqueness)
                    .map(Uniqueness::valueOf)
                    .orElseThrow(ex -> new IllegalArgumentException(String.format(FAIL_FORMAT, leaderUniqueness)));
        }
    }
}
