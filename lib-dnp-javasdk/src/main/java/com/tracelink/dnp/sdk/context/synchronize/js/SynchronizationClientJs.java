package com.tracelink.dnp.sdk.context.synchronize.js;

import com.tracelink.dnp.api.context.synchronize.LeaderElectClient;
import com.tracelink.dnp.api.context.synchronize.SynchronizationClient;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsEnum;
import com.tracelink.dnp.sdk.annotations.js.JsEnumValue;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.synchronize.SynchronizationClientImpl;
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
public class SynchronizationClientJs extends SynchronizationClientImpl {

    private ReferencedObject<GraalContext> contextRef;

    public SynchronizationClientJs(ModuleContext moduleContext) {
        super(moduleContext);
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
                    @JsParameter(type = JsLeaderUniqueness.class,
                            isArray = true,
                            name = "leaderUniqueness",
                            description = "Leader uniqueness")
            },
            returnType = @JsReturnType(type = LeaderElectClientJs.class,
                    description = "Leader Election client"))
    @HostAccess.Export
    public LeaderElectClient leader(String leaderName, String... leaderUniqueness) {
        EnumSet<SynchronizationClient.LeaderUniqueness> uniqueness;
        if (leaderUniqueness == null || leaderUniqueness.length == 0) {
            uniqueness = EnumSet.allOf(SynchronizationClient.LeaderUniqueness.class);
        } else if (leaderUniqueness.length == 1 && StringUtils.equalsIgnoreCase(leaderUniqueness[0], "NONE")) {
            uniqueness = EnumSet.noneOf(SynchronizationClient.LeaderUniqueness.class);
        } else {
            Set<SynchronizationClient.LeaderUniqueness> uniquenessSet = Arrays.stream(leaderUniqueness)
                    .filter(StringUtils::isNotBlank)
                    .map(String::trim)
                    .map(String::toUpperCase)
                    .filter(str -> !str.equals("NONE"))
                    .map(JsLeaderUniqueness::convert)
                    .collect(Collectors.toSet());
            uniqueness = EnumSet.copyOf(uniquenessSet);
        }

        LeaderElectClient client = super.leader(leaderName, uniqueness);
        return new LeaderElectClientJs(client, contextRef);
    }

    @JsEnum(displayName = "LeaderUniqueness",
            description = "Leader uniqueness",
            values = {
                    @JsEnumValue(name = "MODULE", value = "MODULE"),
                    @JsEnumValue(name = "VERSION", value = "VERSION"),
                    @JsEnumValue(name = "MANIFEST", value = "MANIFEST"),
                    @JsEnumValue(name = "NONE", value = "NONE")
            })
    private static class JsLeaderUniqueness {
        private static final String FAIL_FORMAT = "Invalid LeaderUniqueness '%s', expecting one of "
                + Arrays.toString(SynchronizationClient.LeaderUniqueness.values());

        static SynchronizationClient.LeaderUniqueness convert(String leaderUniqueness) {
            return Try.ofNullable(leaderUniqueness)
                    .map(SynchronizationClient.LeaderUniqueness::valueOf)
                    .orElseThrow(ex -> new IllegalArgumentException(String.format(FAIL_FORMAT, leaderUniqueness)));
        }
    }
}
