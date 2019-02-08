package com.tracelink.tde.sdk;

import io.vertx.core.Launcher;
import io.vertx.core.VertxOptions;
import io.vertx.ext.dropwizard.DropwizardMetricsOptions;
import io.vertx.spi.cluster.hazelcast.HazelcastClusterManager;

public class TLLauncher extends Launcher {

    @Override
    public void beforeStartingVertx(VertxOptions options) {
        super.beforeStartingVertx(options);

        options.setClusterManager(new HazelcastClusterManager())
                .setClustered(true)
                .setMetricsOptions(new DropwizardMetricsOptions().setRegistryName("default").setEnabled(true));
    }

    public static void main(String[] args) {
        new TLLauncher().dispatch(args);
    }
}
