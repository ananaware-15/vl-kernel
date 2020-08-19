package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.Launcher;
import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.micrometer.impl.VertxMetricsFactoryImpl;
import io.vertx.spi.cluster.ignite.IgniteClusterManager;
import org.apache.commons.io.IOUtils;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.nio.file.Paths;
import java.util.UUID;

public class TLLauncher extends Launcher {
    private IgniteClusterManager clusterManager;

    /**
     * Main entrypoint for program
     *
     * @param args - CLI args
     */

    public static void main(String[] args) {
        System.setProperty("vertx.logger-delegate-factory-class-name",
                "io.vertx.core.logging.SLF4JLogDelegateFactory");
        var argsList = Lists.newArrayList(args);
        argsList.add("-cluster");
        new TLLauncher().dispatch(argsList.toArray(new String[argsList.size()]));
    }

    @Override
    public void beforeStartingVertx(VertxOptions options) {
        final boolean isLocal = new PropertiesUtils().isLocal();
        final String clusterIgnitePath = "/usr/src/app/config/ignite.xml";
        final String localIgnitePath = "/ignite.xml";
        URL url;
        //DEBUG STATEMENT, By default vertx sets the eventLoopSIze to  2 * Runtime.getRuntime().availableProcessors();
        // Checking out that value
        // TODO REMOVE THIS
        var availableProcessors = 2 * Runtime.getRuntime().availableProcessors();
        System.out.println(" DEFAULT_EVENT_LOOP_POOL_SIZE: " + availableProcessors);
        // TODO REMOVE THIS
        options.setEventLoopPoolSize(50);
        super.beforeStartingVertx(options);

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

        InputStream content;
        try {
            if (isLocal) {
                url = TLLauncher.this.getClass().getResource(localIgnitePath);
                content = TLLauncher.this.getClass().getResourceAsStream(localIgnitePath);
                System.out.println("When running an app locally start Zookeeper Server before the app starts!\n"
                        + "In order to do that first install the Zookeeper Server by running on a terminal "
                        + "the command \"brew install zookeeper\" and then run \"zkServer start\"\n"
                        + "In order to stop Zookeeper Server run \"zkServer stop\"");
            } else {
                url = Try.of(() -> Paths.get(clusterIgnitePath).toUri().toURL())
                        .getOrElseGet(ign -> null);
                content = new FileInputStream(clusterIgnitePath);
            }

            System.out.printf("Ignite FIle URL: %s \n\t Ignite File Content: %s", url,
                    IOUtils.toString(content, "UTF-8"));

            this.clusterManager = new IgniteClusterManager(url);
            options.setMetricsOptions(micrometerMetricsOptions)
                    .setClusterManager(clusterManager)
                    .setHAEnabled(false)
                    .setQuorumSize(20);
        } catch (IOException e) {
            e.printStackTrace();
        }
    }

    @Override
    public void afterStartingVertx(Vertx vertx) {
        UUID localNodeId = UUID.fromString(clusterManager.getNodeId());
        vertx.setPeriodic(2000L, aLong -> {
            boolean active = Try.success(true)
                    .map(() -> clusterManager.getIgniteInstance().cluster().pingNode(localNodeId))
                    .orElse(false);
            if (!active) {
                System.out.printf("%s with nodeId %s has left the cluster and is not active any more. "
                                + "Initiating Vertx shutdown...\n",
                        clusterManager.getNodeInfo().toString(), localNodeId);
                vertx.close(closeResult -> System.exit(1));
            }
        });
    }
}
