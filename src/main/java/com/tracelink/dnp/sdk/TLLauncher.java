package com.tracelink.dnp.sdk;

import io.jaegertracing.Configuration;
import io.jaegertracing.internal.samplers.ConstSampler;
import io.opentracing.Tracer;
import io.vertx.core.Launcher;
import io.vertx.core.VertxOptions;
import io.vertx.ext.dropwizard.DropwizardMetricsOptions;
import io.vertx.tracing.opentracing.OpenTracingOptions;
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


//        Configuration.SamplerConfiguration samplerConfig = Configuration.SamplerConfiguration.fromEnv()
//                .withType(ConstSampler.TYPE)
//                .withParam(1);
//
//        Configuration.ReporterConfiguration reporterConfig = Configuration.ReporterConfiguration.fromEnv()
//                .withLogSpans(true);
//
//        Configuration config = Configuration.fromEnv()
//                .withSampler(samplerConfig)
//                .withReporter(reporterConfig);
//
//        Tracer tracer = config.getTracer();
//        options.setTracingOptions(
//                new OpenTracingOptions(tracer).setEnabled(true)
//        );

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
