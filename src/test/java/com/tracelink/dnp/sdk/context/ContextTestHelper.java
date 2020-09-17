package com.tracelink.dnp.sdk.context;

import com.tracelink.dnp.api.context.configuration.ConfigurationClient;
import com.tracelink.dnp.api.context.headers.EventHeaders;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.transport.rx.TransportClientRx;
import com.tracelink.dnp.api.context.worldview.ElasticSearchClient;
import com.tracelink.dnp.api.context.worldview.S3Client;
import com.tracelink.dnp.api.context.worldview.rx.ElasticSearchClientRx;
import com.tracelink.dnp.api.context.worldview.rx.S3ClientRx;
import com.tracelink.dnp.sdk.config.MPFConfigRetrieverRegistry;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.sdk.metrics.MetricTestUtils;
import com.tracelink.dnp.sdk.mpf.consume.MPFMessagePipelineManagerRegistry;
import com.tracelink.dnp.sdk.mpf.produce.ProducerRegistry;
import com.tracelink.dnp.sdk.smclient.rx.SMClientRxFactory;
import com.tracelink.dnp.sm.VaultClient;
import com.tracelink.dnp.utils.functional.Try;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Maybe;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.reactivex.core.Vertx;
import io.vertx.reactivex.kafka.client.producer.KafkaProducer;
import org.junit.Before;
import org.mockito.ArgumentMatchers;
import org.mockito.Mock;
import org.powermock.api.mockito.PowerMockito;
import org.powermock.core.classloader.annotations.PrepareForTest;

@PrepareForTest({DnpContextImpl.class, DnpContextRxImpl.class, BackendRegistries.class, DefaultMetricRegistry.class,
        MPFConfigRetrieverRegistry.class, ProducerRegistry.class,
        KafkaProducer.class, MPFMessagePipelineManagerRegistry.class, SMClientRxFactory.class})
public class ContextTestHelper {

    protected MetricTestUtils metricTestUtils;

    @Mock
    protected Counter processEventSuccess;

    @Mock
    protected Counter processEventFailed;

    @Mock
    protected Timer processEvent;

    @Before
    public void beforeEach() throws Exception {
        System.setProperty("local", "true");

        mockAWSClient();
        mockAWSClientRx();

        mockSecretClientRx();

        processEventSuccess = PowerMockito.mock(Counter.class);
        processEventFailed = PowerMockito.mock(Counter.class);
        processEvent = PowerMockito.mock(Timer.class);

        metricTestUtils = new MetricTestUtils();
        metricTestUtils.addCounter(processEventSuccess, "success");
        metricTestUtils.addCounter(processEventFailed, "failed");
        metricTestUtils.addTimer(processEvent, "processEvent");
        MPFTestBaseHelper.initMocks();
    }

    public static void mockAWSClient() {
        mockAWSClient(PowerMockito.mock(S3Client.class),
                PowerMockito.mock(ElasticSearchClient.class));
    }

    public static void mockAWSClient(S3Client s3Client,
                                     ElasticSearchClient elasticSearchClient) {
        PowerMockito.spy(DnpContextImpl.class);
        Try.run(() -> {
            PowerMockito.doReturn(s3Client).when(DnpContextImpl.class,
                    "getS3",
                    ArgumentMatchers.any(Vertx.class),
                    ArgumentMatchers.any(EventHeaders.class),
                    ArgumentMatchers.any(ContextLogger.class),
                    ArgumentMatchers.any(ModuleContext.class));
            PowerMockito.doReturn(elasticSearchClient).when(DnpContextImpl.class,
                    "getElasticSearch",
                    ArgumentMatchers.any(Vertx.class),
                    ArgumentMatchers.any(EventHeaders.class),
                    ArgumentMatchers.any(ContextLogger.class),
                    ArgumentMatchers.any(ModuleContext.class));
        });
    }

    public static void mockAWSClientRx() {
        mockAWSClientRx(PowerMockito.mock(S3ClientRx.class),
                PowerMockito.mock(ElasticSearchClientRx.class));
    }

    public static void mockAWSClientRx(S3ClientRx s3ClientRx,
                                       ElasticSearchClientRx elasticSearchClientRx) {
        PowerMockito.spy(DnpContextRxImpl.class);
        Try.run(() -> {
            PowerMockito.doReturn(s3ClientRx).when(DnpContextRxImpl.class,
                    "getS3",
                    ArgumentMatchers.any(Vertx.class),
                    ArgumentMatchers.any(EventHeaders.class),
                    ArgumentMatchers.any(ContextLogger.class),
                    ArgumentMatchers.any(ModuleContext.class),
                    ArgumentMatchers.any());
            PowerMockito.doReturn(elasticSearchClientRx).when(DnpContextRxImpl.class,
                    "getElasticSearch",
                    ArgumentMatchers.any(Vertx.class),
                    ArgumentMatchers.any(EventHeaders.class),
                    ArgumentMatchers.any(ContextLogger.class),
                    ArgumentMatchers.any(ModuleContext.class));
        });
    }

    public static void mockSecretClientRx() {
        mockSecretClientRx(PowerMockito.mock(VaultClient.class));
    }

    public static void mockSecretClientRx(VaultClient vaultClientRx) {
        PowerMockito.spy(SMClientRxFactory.class);
        Try.run(() ->
                PowerMockito.doReturn(Maybe.just(vaultClientRx)).when(SMClientRxFactory.class,
                        "getInstance",
                        ArgumentMatchers.any(DnpContextBuilder.class),
                        ArgumentMatchers.any(TransportClientRx.class),
                        ArgumentMatchers.any(ConfigurationClient.class)));
    }
}
