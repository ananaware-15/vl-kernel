package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.vertx.core.Launcher;
import io.vertx.core.VertxOptions;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.micrometer.impl.VertxMetricsFactoryImpl;
import io.vertx.spi.cluster.ignite.IgniteClusterManager;

import java.io.IOException;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

public class TLLauncher extends Launcher {
    /**
     * Main entrypoint for program
     *
     * @param args - CLI args
     */
    public static void main(String[] args) {
        System.setProperty("vertx.logger-delegate-factory-class-name", "io.vertx.core.logging.SLF4JLogDelegateFactory");
        System.setProperty("hazelcast.logging.type", "slf4j");
        var argsList = Lists.newArrayList(args);
        argsList.add("-cluster");
        new TLLauncher().dispatch(argsList.toArray(new String[argsList.size()]));
    }

    @Override
    public void beforeStartingVertx(VertxOptions options) {
        final boolean IS_LOCAL = new PropertiesUtils().isLocal();
        URL url;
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
        if (IS_LOCAL) {
            var i = TLLauncher.this.getClass().getName();
            url = TLLauncher.this.getClass().getResource("/ignite.xml");
        } else {
            url = Try.of(() -> Paths.get("/usr/src/app/config/ignite.xml").toUri().toURL())
                    .getOrElseGet(ign -> null);
        }
        // TODO DEBUG STATEMENTS REMOVE THEM
        try {
            System.out.printf("Ignite FIle URL: %s \n\t Ignite File Content: %s", url,
                    Files.readString(Path.of(url.getPath())));
        } catch (IOException e) {
            e.printStackTrace();
        }
        // TODO ABOVE DEBUG STATEMENTS REMOVE THEM
        options.setMetricsOptions(micrometerMetricsOptions)
                .setClusterManager(new IgniteClusterManager(url))
                .setHAEnabled(false)
                .setQuorumSize(20);
    }

}
