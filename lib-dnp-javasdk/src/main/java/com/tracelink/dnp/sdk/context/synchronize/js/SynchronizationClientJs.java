package com.tracelink.dnp.sdk.context.synchronize.js;

import com.tracelink.dnp.api.context.synchronize.LeaderElectClient;
import com.tracelink.dnp.api.context.synchronize.Uniqueness;
import com.tracelink.dnp.api.context.synchronize.rx.LockClientRx;
import com.tracelink.dnp.api.context.synchronize.rx.SynchronizationClientRx;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsEnum;
import com.tracelink.dnp.sdk.annotations.js.JsEnumValue;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.js.JsJava;
import com.tracelink.dnp.sdk.graal.GraalContext;
import com.tracelink.dnp.sdk.pool.ReferencedObject;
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
    private final JsJava jsJava;
    private ReferencedObject<GraalContext> contextRef;

    public SynchronizationClientJs(SynchronizationClientRx delegate, JsJava jsJava) {
        this.delegate = delegate;
        this.jsJava = jsJava;
    }

    public void init(ReferencedObject<GraalContext> contextRef) {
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
        try {
            System.out.printf("LOCK : SynchronizationClientJs 1 lock(%s, %s)\n", lockName, Arrays.toString(lockUniqueness));
            EnumSet<Uniqueness> uniqueness = convertUniqueness(lockUniqueness);
            System.out.printf("LOCK : SynchronizationClientJs 2 lock(%s, %s)\n", lockName, uniqueness);
            LockClientRx client = delegate.lock(lockName, uniqueness);
            System.out.printf("LOCK : SynchronizationClientJs 3 delegate.lock()=%s\n", client);
            return new LockClientJs(client, jsJava);
        } catch (Throwable ex) {
            ex.printStackTrace();
            throw new RuntimeException(ex);
        }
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
