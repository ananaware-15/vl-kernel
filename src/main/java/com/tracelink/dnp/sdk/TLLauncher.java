package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.Launcher;
import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import io.vertx.core.eventbus.impl.EventBusImpl;
import io.vertx.core.impl.utils.ConcurrentCyclicSequence;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.micrometer.impl.VertxMetricsFactoryImpl;
import io.vertx.spi.cluster.ignite.IgniteClusterManager;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.reflect.FieldUtils;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.URL;
import java.nio.file.Paths;
import java.util.UUID;
import java.util.concurrent.ConcurrentMap;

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
        final boolean isLocal = new PropertiesUtils().isLocal();
        if (isLocal) {
            argsList.add("-cp");
            argsList.add("com.tracelink.dnp.sdk.TLLauncher");
        }
        new TLLauncher().dispatch(argsList.toArray(new String[argsList.size()]));
    }

    @Override
    public void beforeStartingVertx(VertxOptions options) {
        final boolean isLocal = new PropertiesUtils().isLocal();
        final String clusterIgnitePath = "/usr/src/app/config/ignite.xml";
        final String localIgnitePath = "/ignite.xml";
        URL url;
        options.setEventLoopPoolSize(10);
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
//        vertx.setPeriodic(2000L, aLong -> {
//            boolean active = Try.success(true)
//                    .map(() -> clusterManager.getIgniteInstance().cluster().pingNode(localNodeId))
//                    .orElse(false);
//            if (!active) {
//                System.out.printf("%s with nodeId %s has left the cluster and is not active any more. "
//                                + "Initiating Vertx shutdown...\n",
//                        clusterManager.getNodeInfo().toString(), localNodeId);
//                vertx.close(closeResult -> System.exit(1));
//            }
//        });

//        vertx.setPeriodic(2000L, aLong -> {
//            EventBusImpl ebi = ((EventBusImpl) vertx.eventBus());
//            Try.of(() -> FieldUtils.readField(ebi, "handlerMap", true))
//                        .mapTry(obj -> ((ConcurrentMap<?, ?>) obj))
//                        .onSuccess(handlerMap -> {
//                            StringBuilder builder = new StringBuilder("VertX EventBus Handler Map:").append("\n");
//                            handlerMap.forEach((key, value) -> {
//                                ConcurrentCyclicSequence<?> sequence = (ConcurrentCyclicSequence<?>) value;
//                                builder.append("- ").append(key).append("=").append(sequenceToString(sequence))
//                                            .append("\n");
//                            });
//                            System.out.println(builder.toString());
//                        });
//        });
    }

    private String sequenceToString(ConcurrentCyclicSequence<?> sequence) {
        return String.format("idx=%d/%d %s", sequence.index(), sequence.size(),
                    Lists.newArrayList(sequence.iterator()));
    }
}
