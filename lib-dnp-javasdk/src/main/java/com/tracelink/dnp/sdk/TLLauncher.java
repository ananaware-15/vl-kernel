package com.tracelink.dnp.sdk;

import com.google.common.collect.Lists;

import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.opus.clustermanager.redis.RedisClusterManager;
import com.tracelink.opus.clustermanager.redis.client.RedisClientConfig;
import com.uber.rxdogtag.RxDogTag;
import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.propagation.ContextPropagators;
import io.opentelemetry.exporter.logging.LoggingSpanExporter;
import io.opentelemetry.exporter.otlp.trace.OtlpGrpcSpanExporter;
import io.opentelemetry.sdk.OpenTelemetrySdk;
import io.opentelemetry.sdk.resources.Resource;
import io.opentelemetry.sdk.trace.SdkTracerProvider;
import io.opentelemetry.sdk.trace.export.BatchSpanProcessor;
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor;
import io.opentelemetry.semconv.resource.attributes.ResourceAttributes;
import io.vertx.core.Vertx;
import io.vertx.core.VertxOptions;
import io.vertx.core.http.HttpServerOptions;
import io.vertx.core.impl.VertxInternal;
import io.vertx.core.impl.logging.LoggerFactory;
import io.vertx.core.tracelink.TLLauncherInternal;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.micrometer.impl.VertxMetricsFactoryImpl;
import io.vertx.tracing.opentelemetry.OpenTelemetryOptions;

import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

public class TLLauncher extends TLLauncherInternal {
    private static final AtomicBoolean SHUTDOWN_IN_PROGRESS = new AtomicBoolean(false);
    private RedisClusterManager clusterManager;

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

    /**
     * Returns true if the program is being shutdown. False otherwise.
     *
     * @return true if the program is being shutdown. False otherwise.
     */
    public static boolean isShutdownInProgress() {
        return SHUTDOWN_IN_PROGRESS.get();
    }

    public static void setShutdownInProgress() {
        SHUTDOWN_IN_PROGRESS.set(true);
    }

    @Override
    public void beforeStartingVertx(VertxOptions options) {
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

        if (PropertiesUtils.isLocal()) {
            var redisClientConfig = RedisClientConfig.getDefaultConfig();
            redisClientConfig.setLocal(true);
            this.clusterManager = new RedisClusterManager(redisClientConfig);
        } else { // run with default config
            this.clusterManager = new RedisClusterManager();
        }

        options.setMetricsOptions(micrometerMetricsOptions)
                .setClusterManager(clusterManager)
                .setTracingOptions(setUpOpenTelemetryOptions())
                .setHAEnabled(false)
                .setQuorumSize(20);
    }

    private OpenTelemetryOptions setUpOpenTelemetryOptions() {
        // Export traces to Jaeger over OTLP
        // Default endpoint: http://localhost:4317
        OtlpGrpcSpanExporter jaegerOtlpExporter =
                OtlpGrpcSpanExporter.builder()
                        .setTimeout(30, TimeUnit.SECONDS)
                        .build();

        // TODO update serviceName to be app or module name - maybe this can be attribute instead
        Resource serviceNameResource =
                Resource.create(Attributes.of(ResourceAttributes.SERVICE_NAME, "kernel"));

        SdkTracerProvider sdkTracerProvider = SdkTracerProvider.builder()
                .addSpanProcessor(BatchSpanProcessor.builder(jaegerOtlpExporter).build())
                .addSpanProcessor(SimpleSpanProcessor.create(new LoggingSpanExporter()))
                .setResource(Resource.getDefault().merge(serviceNameResource))
                .build();

        OpenTelemetry openTelemetry = OpenTelemetrySdk.builder()
                .setTracerProvider(sdkTracerProvider)
                .setPropagators(ContextPropagators.create(W3CTraceContextPropagator.getInstance()))
                .buildAndRegisterGlobal();
        return new OpenTelemetryOptions(openTelemetry);
    }

    @Override
    public void afterStartingVertx(Vertx vertx) {
        VertxInternal vertxInternal = (VertxInternal) vertx;
        if (vertxInternal.haManager() != null) {
            ((VertxInternal) vertx).haManager().stop();
        }
    }
}
