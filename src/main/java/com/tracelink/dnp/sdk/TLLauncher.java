package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.health.liveness.LivenessManager;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.uber.rxdogtag.RxDogTag;
import io.reactivex.disposables.Disposable;
import io.reactivex.schedulers.Schedulers;
import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.tracelink.TLLauncherInternal;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.micrometer.impl.VertxMetricsFactoryImpl;
import io.vertx.spi.cluster.ignite.IgniteClusterManager;
import io.vertx.spi.cluster.ignite.util.ConfigHelper;
import org.apache.ignite.logger.slf4j.Slf4jLogger;

import java.net.URL;
import java.nio.file.Paths;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class TLLauncher extends TLLauncherInternal {
    private IgniteClusterManager clusterManager;
    private static final AtomicBoolean SHUTDOWN_INITIATED = new AtomicBoolean();
    private static final long CLUSTER_PING_MS = 2000;
    private static Disposable clusterPingTask = null;

    /**
     * Main entrypoint for program
     *
     * @param args - CLI args
     */
    public static void main(String[] args) {
        RxDogTag.install();
        System.setProperty("vertx.logger-delegate-factory-class-name",
                "io.vertx.core.logging.SLF4JLogDelegateFactory");
        var argsList = Lists.newArrayList(args);
        argsList.add("-cluster");
        new TLLauncher().dispatch(argsList.toArray(new String[0]));
    }

    @Override
    public void beforeStartingVertx(VertxOptions options) {
        final boolean isLocal = PropertiesUtils.isLocal();
        final String clusterIgnitePath = "/usr/src/app/config/ignite.xml";
        final String localIgnitePath = "/ignite.xml";
        URL url;
        options.setEventLoopPoolSize(20);
        super.beforeStartingVertx(options);

        /*
        We need to set the metrics factory explicitly to the one
        from micrometer library (io.vertx.micrometer.impl.VertxMetricsFactoryImpl).
        Otherwise if there is for example an application that has the DropWizard and Micrometer libraries available
        Vertex loads factories from both libraries and picks the first one. Which happens to be the DropWizard one.
        Causing the io.vertx.micrometer.backends.BackendRegistries not loading the default registry.
        */
        VertxPrometheusOptions vertxPrometheusOptions = new VertxPrometheusOptions();
        vertxPrometheusOptions.setEnabled(true);

        if (PropertiesUtils.isLocalMetrics()) {
            int port = PropertiesUtils.localMetricsPort();
            vertxPrometheusOptions
                    .setStartEmbeddedServer(true)
                    .setEmbeddedServerOptions(new HttpServerOptions().setPort(port))
                    .setEmbeddedServerEndpoint("/metrics");
        }

        MicrometerMetricsOptions micrometerMetricsOptions =
                new MicrometerMetricsOptions()
                        .setPrometheusOptions(vertxPrometheusOptions)
                        .setEnabled(true);
        micrometerMetricsOptions.setFactory(new VertxMetricsFactoryImpl());


        if (isLocal) {
            url = TLLauncher.this.getClass().getResource(localIgnitePath);
            System.out.println("When running an app locally start Zookeeper Server before the app starts!\n"
                    + "In order to do that first install the Zookeeper Server by running on a terminal "
                    + "the command \"brew install zookeeper\" and then run \"zkServer start\"\n"
                    + "In order to stop Zookeeper Server run \"zkServer stop\"");
        } else {
            url = Try.of(() -> Paths.get(clusterIgnitePath).toUri().toURL())
                    .getOrElseGet(ign -> null);
        }

        var igniteOptions = ConfigHelper.loadConfiguration(url);
        igniteOptions.setGridLogger(new Slf4jLogger());
        this.clusterManager = new IgniteClusterManager(igniteOptions);
        options.setMetricsOptions(micrometerMetricsOptions)
                .setClusterManager(clusterManager)
                .setHAEnabled(false)
                .setQuorumSize(20);

    }

    @Override
    public void afterStartingVertx(Vertx vertx) {
        ((VertxInternal) vertx).haManager().stop();

        if (!PropertiesUtils.isLocal() || PropertiesUtils.isLocalIgnite()) {
            UUID localNodeId = UUID.fromString(clusterManager.getNodeId());
            String nodeInfo = clusterManager.getNodeInfo().toString();
            clusterPingTask = Schedulers.io().schedulePeriodicallyDirect(() -> {
                boolean active = Try.success(true)
                        .map(() -> clusterManager.getIgniteInstance().cluster().pingNode(localNodeId))
                        .orElse(false);

                if (!active) {
                    shutdown(vertx, nodeInfo, localNodeId);
                }
            }, CLUSTER_PING_MS, CLUSTER_PING_MS, TimeUnit.MILLISECONDS);
        }
    }

    private void shutdown(Vertx vertx, String nodeInfo, UUID localNodeId) {

        // Note: Once vertx is shutdown it will not accept further connections and
        // kubernetes will automatically kill the pod if liveness probe is configured.
        LivenessManager.getInstance()
                .setAliveStatusFalse("clusterManager ping failed");

        System.out.printf("Liveness failed with reason: %s\n",
                LivenessManager.getInstance().getLivenessStatus().getReasonCode());

        Optional.ofNullable(clusterPingTask).ifPresent(Disposable::dispose);

        if (SHUTDOWN_INITIATED.getAndSet(true)) {
            //if shutdownInitiated is true just close vertex.
            vertx.close();
        } else {
            System.out.printf(
                    "%s with nodeId %s has left the cluster and is not active any more. "
                            + "Thread [%s] Initiating Vertx shutdown...\n",
                    nodeInfo, localNodeId, Thread.currentThread().getName());
            vertx.close(closeResult -> {
                if (closeResult.succeeded()) {
                    System.out.printf("Vertx shutdown: %s", closeResult.succeeded());
                } else {
                    System.out.printf("Vertx Shutdown failed: %s ", closeResult.cause());
                }
                System.exit(1);
            });
        }
    }

    private static boolean isLocalMetricsEnabled() {
        return Boolean.valueOf(System.getProperty("localMetricsEnabled","false"));
    }
}
