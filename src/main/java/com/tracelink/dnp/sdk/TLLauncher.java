package com.tracelink.dnp.sdk;

import io.vertx.core.Launcher;
import io.vertx.core.VertxOptions;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.micrometer.impl.VertxMetricsFactoryImpl;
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

        MicrometerMetricsOptions micrometerMetricsOptions =
                new MicrometerMetricsOptions()
                        .setPrometheusOptions(new VertxPrometheusOptions().setEnabled(true))
                        .setEnabled(true);
        //We need to set the metrics factory explicitly to the one
        //from micrometer library (io.vertx.micrometer.impl.VertxMetricsFactoryImpl).
        //Otherwise if there is for example an application that has the DropWizard and Micrometer libraries available
        //Vertex loads factories from both libraries and picks the first one. Which happens to be the DropWizard one.
        //Causing the io.vertx.micrometer.backends.BackendRegistries not loading the default registry.
        micrometerMetricsOptions.setFactory(new VertxMetricsFactoryImpl());

        options.setClustered(true)
                .setMetricsOptions(micrometerMetricsOptions);

        if (isLocal) {
            options.setClusterHost("127.0.0.1").setClusterPublicHost("127.0.0.1");
        }
    }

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

}
