package com.tracelink.dnp.sdk;

import io.vertx.core.Launcher;
import io.vertx.core.VertxOptions;
import io.vertx.core.eventbus.EventBusOptions;
import io.vertx.ext.dropwizard.DropwizardMetricsOptions;
import io.vertx.spi.cluster.ignite.IgniteClusterManager;
import org.apache.commons.lang3.StringUtils;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.spi.discovery.zk.ZookeeperDiscoverySpi;

import java.util.Optional;

public class TLLauncher extends Launcher {

    @Override
    public void beforeStartingVertx(VertxOptions options) {
        super.beforeStartingVertx(options);

        Boolean isLocal = Optional.ofNullable(System.getProperty("local", "false"))
                .filter(StringUtils::isNotEmpty)
                .map(Boolean::valueOf)
                .orElse(false);


        // IGNITE CODE. - UNDER CONSTRUCTION
        /*
            Deliberately in one place for testing. This can be teased out into separate configuration sections
            as necessary.

            NOTE: There is also a way we can load initial ignite configuration via an XML file.
            I don't really have a strong opinion towards either.
            - XML file is less flexible, but less code/less to maintain.
         */
        ZookeeperDiscoverySpi discoverySpi = new ZookeeperDiscoverySpi();
        discoverySpi
                .setZkConnectionString("127.0.0.1:2181")
                .setSessionTimeout(30_000)
                .setZkRootPath("/data")
                .setJoinTimeout(10_000);

        IgniteConfiguration igniteConfiguration = new IgniteConfiguration();
        igniteConfiguration
                .setDiscoverySpi(discoverySpi);
        EventBusOptions eventBusOptions = options.getEventBusOptions();
        if (isLocal) {
            eventBusOptions.setClustered(true)
                    .setHost("127.0.0.1")
                    .setClusterPublicHost("127.0.0.1");

            options.setEventBusOptions(eventBusOptions)
                    .setClusterManager(new IgniteClusterManager(igniteConfiguration))
                    .setMetricsOptions(new DropwizardMetricsOptions()
                            .setJmxEnabled(true)
                            .setRegistryName("default")
                            .setEnabled(true));
        } else {
            eventBusOptions.setClustered(true);
            options.setEventBusOptions(eventBusOptions)
                    .setClusterManager(new IgniteClusterManager(igniteConfiguration))
                    .setMetricsOptions(new DropwizardMetricsOptions()
                            .setJmxEnabled(true)
                            .setRegistryName("default")
                            .setEnabled(true));
        }
    }

    /**
     * Main entrypoint for program
     * @param args - CLI args
     */
    public static void main(String[] args) {
        System.setProperty("vertx.logger-delegate-factory-class-name", "io.vertx.core.logging.SLF4JLogDelegateFactory");
        System.setProperty("hazelcast.logging.type", "slf4j");
        new TLLauncher().dispatch(args);
    }

}
