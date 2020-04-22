package com.tracelink.dnp.sdk;

import io.vertx.core.Launcher;
import io.vertx.core.VertxOptions;
import io.vertx.core.eventbus.EventBusOptions;
import io.vertx.ext.dropwizard.DropwizardMetricsOptions;
import io.vertx.spi.cluster.ignite.IgniteClusterManager;
import org.apache.commons.lang3.StringUtils;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi;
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

        TcpCommunicationSpi communicationSpi = new TcpCommunicationSpi();
        communicationSpi
                // 1000 -> 10000
                .setConnectTimeout(10000)
                // 30000 -> 100 000
                .setIdleConnectionTimeout(100000)
                // duplex comm (discrete channels for i and o), default is false
                .setUsePairedConnections(true)
                // Local Port, this is the default, but this lets us easily swap for debugging
                .setLocalPort(47100)
                // create a range ... this is also a default so it shouldn't be an issue
                .setLocalPortRange(100);

        ZookeeperDiscoverySpi discoverySpi = new ZookeeperDiscoverySpi();
        discoverySpi
                .setSessionTimeout(30_0000)
                .setZkRootPath("/data")
                .setJoinTimeout(10_0000);

        IgniteConfiguration igniteConfiguration = new IgniteConfiguration();

        if (isLocal) {
            EventBusOptions eventBusOptions = options.getEventBusOptions();
            eventBusOptions.setHost("127.0.0.1")
                    .setClusterPublicHost("127.0.0.1")
                    .setClustered(true);
            discoverySpi.setZkConnectionString("127.0.0.1:2181");
            igniteConfiguration
                    .setCommunicationSpi(communicationSpi)
                    .setDiscoverySpi(discoverySpi);
            options.setEventBusOptions(eventBusOptions)
                    .setClusterManager(new IgniteClusterManager(igniteConfiguration))
                    .setMetricsOptions(new DropwizardMetricsOptions()
                            .setJmxEnabled(true)
                            .setRegistryName("default")
                            .setEnabled(true));
        } else {
            EventBusOptions eventBusOptions = options.getEventBusOptions();
            eventBusOptions.setClustered(true);
            // Hardcoded to see if it works in cluster
            discoverySpi.setZkConnectionString("172.20.217.48:2181");
            igniteConfiguration
                    .setCommunicationSpi(communicationSpi)
                    .setDiscoverySpi(discoverySpi);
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
