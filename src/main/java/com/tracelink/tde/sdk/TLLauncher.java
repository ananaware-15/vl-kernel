package com.tracelink.tde.sdk;

import com.tracelink.tde.sdk.awsclient.TLS3Client;
import com.tracelink.tde.sdk.awsclient.TLS3ClientRegistry;
import com.tracelink.tde.sdk.awsclient.TLSqsClient;
import com.tracelink.tde.sdk.awsclient.TLSqsClientRegistry;
import io.vertx.core.Launcher;
import io.vertx.core.VertxOptions;
import io.vertx.ext.dropwizard.DropwizardMetricsOptions;
import io.vertx.spi.cluster.hazelcast.HazelcastClusterManager;
import org.apache.commons.lang3.StringUtils;

import java.util.Optional;

public class TLLauncher extends Launcher {

    @Override
    public void beforeStartingVertx(VertxOptions options) {
        super.beforeStartingVertx(options);

        Boolean isLocal = Optional.ofNullable(System.getProperty("local", "false"))
                .filter(StringUtils::isNotEmpty)
                .map(Boolean::valueOf)
                .orElse(false);


        if (isLocal) {
            options.setClustered(true)
                    .setClusterHost("127.0.0.1")
                    .setClusterPublicHost("127.0.0.1")
                    .setMetricsOptions(new DropwizardMetricsOptions()
                            .setJmxEnabled(true)
                            .setRegistryName("default")
                            .setEnabled(true));
        } else {
            options.setClustered(true)
                    .setMetricsOptions(new DropwizardMetricsOptions()
                            .setJmxEnabled(true)
                            .setRegistryName("default")
                            .setEnabled(true));
        }
        TLS3ClientRegistry.setS3Client(new TLS3Client());
        TLSqsClientRegistry.setSqsClient(new TLSqsClient());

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
