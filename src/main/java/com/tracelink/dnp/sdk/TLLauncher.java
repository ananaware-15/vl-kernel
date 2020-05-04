package com.tracelink.dnp.sdk;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.Launcher;
import io.vertx.core.VertxOptions;
import io.vertx.core.eventbus.EventBusOptions;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.micrometer.impl.VertxMetricsFactoryImpl;
import io.vertx.spi.cluster.ignite.IgniteClusterManager;
import org.apache.commons.lang3.StringUtils;
import org.apache.ignite.Ignite;
import org.apache.ignite.IgniteCluster;
import org.apache.ignite.cache.CacheMode;
import org.apache.ignite.cache.CacheRebalanceMode;
import org.apache.ignite.cache.affinity.rendezvous.RendezvousAffinityFunction;
import org.apache.ignite.configuration.CacheConfiguration;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.spi.discovery.zk.ZookeeperDiscoverySpi;
import org.checkerframework.checker.units.qual.C;

import java.net.InetAddress;
import java.util.Objects;
import java.util.Optional;

public class TLLauncher extends Launcher {
    private static final String ENVIRONMENT = StringUtils
            .defaultIfEmpty(System.getenv("NAMESPACE"), "local");
    public static IgniteClusterManager igniteClusterManager;
    private ContextLogger tlLauncherLogger;

    /**
     * Main entrypoint for program
     *
     * @param args - CLI args
     */
    public static void main(String[] args) {
        System.setProperty("vertx.logger-delegate-factory-class-name", "io.vertx.core.logging.SLF4JLogDelegateFactory");
        System.setProperty("hazelcast.logging.type", "slf4j");
        new TLLauncher().dispatch(args);
    }

    @Override
    public void beforeStartingVertx(VertxOptions options) {
        super.beforeStartingVertx(options);
        Boolean isLocal = Optional.ofNullable(System.getProperty("local", "false"))
                .filter(StringUtils::isNotEmpty)
                .map(Boolean::valueOf)
                .orElse(false);

        final String ZK_IP = setUpZookeeperIp(isLocal);

        ZookeeperDiscoverySpi discoverySpi = new ZookeeperDiscoverySpi();
        discoverySpi
                .setClientReconnectDisabled(false)
//                .setSessionTimeout(30_0000)
                .setZkRootPath("/data");
//                .setJoinTimeout(10_0000);

        /*
        We need to set the metrics factory explicitly to the one
        from micrometer library (io.vertx.micrometer.impl.VertxMetricsFactoryImpl).
        Otherwise if there is for example an application that has the DropWizard and Micrometer libraries available
        Vertex loads factories from both libraries and picks the first one. Which happens to be the DropWizard one.
        Causing the io.vertx.micrometer.backends.BackendRegistries not loading the default registry.
        */
        MicrometerMetricsOptions micrometerMetricsOptions =
                new MicrometerMetricsOptions()
                        .setPrometheusOptions(new VertxPrometheusOptions().setEnabled(true))
                        .setEnabled(true);

        micrometerMetricsOptions.setFactory(new VertxMetricsFactoryImpl());

        EventBusOptions eventBusOptions = options.getEventBusOptions();
        eventBusOptions.setClustered(true);
        discoverySpi.setZkConnectionString(ZK_IP);


        RendezvousAffinityFunction affinityFunction = new RendezvousAffinityFunction()
                .setExcludeNeighbors(true)
                .setPartitions(1024);

//        CacheConfiguration cacheConfiguration = new CacheConfiguration()
//                .setEagerTtl(true)                              // DEFAULT
//                // REBALANCE
//                .setRebalanceMode(CacheRebalanceMode.ASYNC)     // DEFAULT
//                .setRebalanceDelay(100)
//                .setRebalanceBatchesPrefetchCount(3)
//                .setRebalanceBatchSize(512)                     // DEFAULT
//                .setName("__vertx.sub")
//                .setReadFromBackup(true)                        // DEFAULT
//                .setCacheMode(CacheMode.REPLICATED)             // DEFAULT
//                .setAffinity(affinityFunction);

        IgniteConfiguration igniteConfiguration = new IgniteConfiguration();

        igniteConfiguration
//                .setCacheConfiguration(cacheConfiguration)
                .setRebalanceThreadPoolSize(4)
                .setDiscoverySpi(discoverySpi);

        igniteClusterManager = new IgniteClusterManager(igniteConfiguration);
        options.setEventBusOptions(eventBusOptions)
                .setMetricsOptions(micrometerMetricsOptions)
                .setClusterManager(igniteClusterManager);
    }

    private String setUpZookeeperIp(Boolean isLocal) {
        tlLauncherLogger = Utils.createLogger(null, "", "tlLauncher", "",
                this.getClass(), "");
        // ED DEBUG LAUNCHING
        Ignite ignite = igniteClusterManager.getIgniteInstance();
        tlLauncherLogger.info("Configured Caches: ", ignite.cacheNames());
        tlLauncherLogger.info("Configured Services: ", ignite.services());
        tlLauncherLogger.info("Cache Configuration: ", ignite.configuration().getCacheConfiguration());
        tlLauncherLogger.info("AsyncMap: ", igniteClusterManager.getAsyncMap("__vertx.subs"));

        if (isLocal) {
            return StringUtils
                    .defaultIfEmpty(System.getenv("ZOOKEEPER_IP"), "127.0.0.1:2181");
        } else {
            String zkDns = StringUtils.join("zk-cs.", ENVIRONMENT, ".svc.cluster.local");
            return Try.of(() -> InetAddress.getByName(zkDns))
                    .filter(Objects::nonNull)
                    .map(InetAddress::getHostAddress)
                    .onSuccess(add -> tlLauncherLogger.info("Address looked up: {}", add))
                    .onFailure(ex -> tlLauncherLogger.error("Error while getting zk host address", ex))
                    .getOrElseGet(ex -> "127.0.0.1:2181");
        }
    }
}
