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
import io.vertx.core.spi.cluster.NodeInfo;
import io.vertx.core.tracelink.TLLauncherInternal;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.micrometer.impl.VertxMetricsFactoryImpl;
import io.vertx.spi.cluster.ignite.IgniteClusterManager;
import io.vertx.spi.cluster.ignite.util.ConfigHelper;
import org.apache.commons.lang3.StringUtils;
import org.apache.ignite.logger.slf4j.Slf4jLogger;

import java.net.URL;
import java.nio.file.Paths;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

public class TLLauncher extends TLLauncherInternal {
    private static final long CLUSTER_PING_MS = 2000;
    private static final AtomicBoolean SHUTDOWN_IN_PROGRESS = new AtomicBoolean(false);
    private IgniteClusterManager clusterManager;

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

    public static void setShutdownInProgress() {
        SHUTDOWN_IN_PROGRESS.set(true);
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
                        .setJvmMetricsEnabled(true)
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
        AtomicReference<Disposable> clusterPingTask = new AtomicReference<>();
        ((VertxInternal) vertx).haManager().stop();

        if (!PropertiesUtils.isLocal() || PropertiesUtils.isLocalIgnite()) {
            var task = Schedulers.io().schedulePeriodicallyDirect(() -> {
                UUID localNodeId = Try.ofNullable(clusterManager.getNodeId())
                        .filter(StringUtils::isNotEmpty)
                        .map(UUID::fromString)
                        .orElse((UUID) null);

                String nodeInfo = Try.ofNullable(clusterManager.getNodeInfo())
                        .map(NodeInfo::toString)
                        .orElse(StringUtils.EMPTY);

                boolean active = Try.ofNullable(localNodeId)
                        .filter(nodeId -> StringUtils.isNotEmpty(nodeInfo))
                        .map(nodeId -> clusterManager.getIgniteInstance().cluster().pingNode(nodeId))
                        .orElse(false);

                if (!active) {
                    if (!SHUTDOWN_IN_PROGRESS.get()) {
                        shutdown(nodeInfo, localNodeId);
                    }
                    Optional.ofNullable(clusterPingTask.get()).ifPresent(Disposable::dispose);
                }
            }, CLUSTER_PING_MS, CLUSTER_PING_MS, TimeUnit.MILLISECONDS);
            clusterPingTask.set(task);
        }
    }

    private void shutdown(String nodeInfo, UUID localNodeId) {

        // Trusting Kubernetes to automatically kill the pod due to liveness probe
        LivenessManager.getInstance()
                .setAliveStatusFalse("clusterManager ping failed");

        System.out.printf("Liveness failed with reason: %s\n",
                LivenessManager.getInstance().getLivenessStatus().getReasonCode());

        System.out.printf("%s with nodeId %s has left the cluster and is not active any more\n", nodeInfo, localNodeId);
        System.out.println("Awaiting shutdown by Liveness probe");
    }
}
