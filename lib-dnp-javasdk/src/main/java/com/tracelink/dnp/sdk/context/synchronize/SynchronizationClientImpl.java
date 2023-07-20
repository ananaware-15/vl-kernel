package com.tracelink.dnp.sdk.context.synchronize;

import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.synchronize.LeaderElectClient;
import com.tracelink.dnp.api.context.synchronize.SynchronizationClient;
import com.tracelink.dnp.sdk.annotations.js.JsClass;
import com.tracelink.dnp.sdk.annotations.js.JsEnum;
import com.tracelink.dnp.sdk.annotations.js.JsEnumValue;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.synchronize.js.LeaderElectClientJs;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.redisclient.leader.LeaderElectRegistry;
import org.apache.commons.lang3.StringUtils;
import org.graalvm.polyglot.HostAccess;

import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

@JsClass(displayName = "SynchronizationClient")
public class SynchronizationClientImpl implements SynchronizationClient {

    private final ModuleContext moduleContext;

    public SynchronizationClientImpl(ModuleContext moduleContext) {
        this.moduleContext = moduleContext;
    }

    /**
     * Get the leader elect client by name and uniqueness.
     *
     * @param leaderName       - Leader name
     * @param leaderUniqueness - Leader uniqueness
     * @return LeaderElectClient
     */
    @Override
    public LeaderElectClient leader(String leaderName, EnumSet<LeaderUniqueness> leaderUniqueness) {
        leaderUniqueness = Optional.ofNullable(leaderUniqueness).orElse(EnumSet.allOf(LeaderUniqueness.class));
        List<String> nameParts = Lists.newArrayList();
        if (leaderUniqueness.contains(LeaderUniqueness.MANIFEST)) {
            nameParts.add(moduleContext.getManifestId());
        }
        if (leaderUniqueness.contains(LeaderUniqueness.MODULE)) {
            nameParts.add(moduleContext.getModuleName());
        }
        if (leaderUniqueness.contains(LeaderUniqueness.VERSION)) {
            nameParts.add(moduleContext.getBuildName());
        }

        nameParts.add(leaderName);
        return getClient(String.join(".", nameParts));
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
        EnumSet<LeaderUniqueness> uniqueness;
        if (leaderUniqueness == null || leaderUniqueness.length == 0) {
            uniqueness = EnumSet.allOf(LeaderUniqueness.class);
        } else if (leaderUniqueness.length == 1 && StringUtils.equalsIgnoreCase(leaderUniqueness[0], "NONE")) {
            uniqueness = EnumSet.noneOf(LeaderUniqueness.class);
        } else {
            Set<LeaderUniqueness> uniquenessSet = Arrays.stream(leaderUniqueness)
                    .filter(StringUtils::isNotBlank)
                    .map(String::trim)
                    .map(String::toUpperCase)
                    .filter(str -> !str.equals("NONE"))
                    .map(JsLeaderUniqueness::convert)
                    .collect(Collectors.toSet());
            uniqueness = EnumSet.copyOf(uniquenessSet);
        }

        LeaderElectClient client = leader(leaderName, uniqueness);
        return new LeaderElectClientJs(client);
    }

    private LeaderElectClient getClient(String name) {
        String fullName = moduleContext.getAppName() + "." + name;

        LeaderElectCollection collection = ModuleCollection.getItem(moduleContext, LeaderElectCollection.class);
        LeaderElectClient client = collection.computeIfAbsent(fullName, LeaderElectRegistry.getProvider()::getClient);

        MetricRegistry metricRegistry = ModuleCollection.getItem(moduleContext, MetricRegistry.class);
        metricRegistry.gauge("leader." + name + ".state", client, cl -> cl.isLeader() ? 1 : 0);
        return client;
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
                + Arrays.toString(LeaderUniqueness.values());

        static LeaderUniqueness convert(String leaderUniqueness) {
            return Try.ofNullable(leaderUniqueness)
                    .map(LeaderUniqueness::valueOf)
                    .orElseThrow(ex -> new IllegalArgumentException(String.format(FAIL_FORMAT, leaderUniqueness)));
        }
    }
}
