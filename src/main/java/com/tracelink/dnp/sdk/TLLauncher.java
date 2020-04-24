package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.Launcher;
import io.vertx.core.VertxOptions;
import io.vertx.core.eventbus.EventBusOptions;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.spi.cluster.ignite.IgniteClusterManager;
import org.apache.commons.lang3.StringUtils;
import org.apache.ignite.configuration.IgniteConfiguration;
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi;
import org.apache.ignite.spi.discovery.zk.ZookeeperDiscoverySpi;

import java.io.File;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

public class TLLauncher extends Launcher {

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

        TcpCommunicationSpi communicationSpi = new TcpCommunicationSpi()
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
        MicrometerMetricsOptions micrometerMetricsOptions =
                new MicrometerMetricsOptions()
                        .setPrometheusOptions(new VertxPrometheusOptions().setEnabled(true))
                        .setEnabled(true);
        IgniteConfiguration igniteConfiguration = new IgniteConfiguration();
        EventBusOptions eventBusOptions = options.getEventBusOptions();
        if (isLocal) {
            eventBusOptions.setHost("127.0.0.1")
                    .setClusterPublicHost("127.0.0.1")
                    .setClustered(true);
            discoverySpi.setZkConnectionString(ZK_IP);
        } else {
            eventBusOptions.setClustered(true);
            discoverySpi.setZkConnectionString(ZK_IP);
            // Commented till verified if working in cluster.
            //discoverySpi.setZkConnectionStrin");
        }
        igniteConfiguration
                .setCommunicationSpi(communicationSpi)
                .setDiscoverySpi(discoverySpi);
        options.setEventBusOptions(eventBusOptions)
                .setMetricsOptions(micrometerMetricsOptions)
                .setClusterManager(new IgniteClusterManager(igniteConfiguration));
    }

    private String setUpZookeeperIp(Boolean isLocal) {
        if (isLocal) {
            return StringUtils
                    .defaultIfEmpty(System.getenv("ZOOKEEPER_IP"), "127.0.0.1:2181");
        } else {
            File file = new File("zxLookup/zkIpLookup.sh");
            List<String> cmd = Lists.newArrayList();
            cmd.add(".");
            cmd.add(file.getAbsolutePath());
            ProcessBuilder processBuilder = new ProcessBuilder();
            processBuilder.command(cmd);
            processBuilder.redirectError(ProcessBuilder.Redirect.INHERIT);
            processBuilder.redirectOutput(ProcessBuilder.Redirect.INHERIT);
            return Try.of(() -> processBuilder.start().waitFor())
                    .filter(Objects::nonNull)
                    .map(x -> System.getenv("ZK_IP"))
                    .orElse("127.0.0.1:2181");

        }
    }
}
