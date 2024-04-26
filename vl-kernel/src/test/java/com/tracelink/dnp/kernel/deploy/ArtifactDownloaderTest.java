package com.tracelink.dnp.kernel.deploy;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.kernel.utils.ModuleContextUtils;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.ModuleType;
import com.tracelink.dnp.testutils.UnitTestUtils;
import io.vertx.micrometer.MicrometerMetricsOptions;
import io.vertx.micrometer.VertxPrometheusOptions;
import io.vertx.micrometer.backends.BackendRegistries;
import io.vertx.micrometer.impl.VertxMetricsFactoryImpl;
import org.junit.Before;
import org.junit.BeforeClass;
import org.junit.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static com.tracelink.dnp.kernel.deploy.ArtifactDownloader.CURRENT_DIR;
import static com.tracelink.dnp.kernel.deploy.ArtifactDownloader.MAX_DOWNLOAD_ATTEMPTS;
import static com.tracelink.dnp.utils.DnpUtils.uuid;
import static org.hamcrest.CoreMatchers.is;
import static org.junit.Assert.assertThat;
import static org.mockito.ArgumentMatchers.any;

@SuppressWarnings("unchecked")
public class ArtifactDownloaderTest {

    private static final String ARTIFACT_BUCKET = "test://unit-test";
    private ContextLogger logger;
    private ModuleContext moduleContext;
    private ArtifactDownloader artifactDownloader;
    private S3AsyncClient s3Client;

    @BeforeClass
    public static void beforeAll() {
        VertxPrometheusOptions vertxPrometheusOptions = new VertxPrometheusOptions().setEnabled(true);
        MicrometerMetricsOptions options = new MicrometerMetricsOptions()
                .setPrometheusOptions(vertxPrometheusOptions)
                .setJvmMetricsEnabled(true)
                .setEnabled(true)
                .setFactory(new VertxMetricsFactoryImpl());

        BackendRegistries.setupBackend(options);
    }

    @Before
    public void beforeEach() {
        logger = Mockito.spy(UnitTestUtils.createUnitTestLogger(getClass()));
        moduleContext = ModuleContext.builder()
                .withModuleType(ModuleType.JAVA.name())
                .withJar(uuid() + ".jar")
                .build();

        artifactDownloader = new ArtifactDownloader(ARTIFACT_BUCKET, logger, moduleContext);
        s3Client = Mockito.spy(Mockito.mock(S3AsyncClient.class));
    }

    @Test
    public void testDownloadArtifactFromBucketSuccess() {
        GetObjectResponse response = GetObjectResponse.builder().build();
        CompletableFuture<GetObjectResponse> future = CompletableFuture.completedFuture(response);
        Mockito.when(s3Client.getObject(any(Consumer.class), any(AsyncResponseTransformer.class))).thenReturn(future);

        String artifactName = ModuleContextUtils.getArtifactName(moduleContext);
        String outputFileName = CURRENT_DIR + "/" + artifactName;

        artifactDownloader.downloadArtifactFromBucket(s3Client)
                .map(path -> {
                    assertThat(path.toString(), is(outputFileName));
                    return path;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        Mockito.verify(s3Client).getObject(any(Consumer.class), any(AsyncResponseTransformer.class));

        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> logArg0 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> logArg1 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> logArg2 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> logArg3 = ArgumentCaptor.forClass(Object.class);

        // Verify "Downloading" log
        Mockito.verify(logger)
                .info(logMsg.capture(), logArg0.capture(), logArg1.capture(), logArg2.capture(), logArg3.capture());
        assertThat(logMsg.getValue(), is("Downloading {} artifact [{}:{}] to [{}]"));
        assertThat(logArg0.getValue().toString(), is("JAVA"));
        assertThat(logArg1.getValue(), is(ARTIFACT_BUCKET));
        assertThat(logArg2.getValue(), is(moduleContext.getJar()));
        assertThat(logArg3.getValue(), is(outputFileName));

        // Verify "Downloaded" log
        Mockito.verify(logger).info(logMsg.capture(), logArg0.capture(), logArg1.capture());
        assertThat(logMsg.getValue(), is("Downloaded [{}] to [{}]"));
        assertThat(logArg0.getValue().toString(), is(artifactName));
        assertThat(logArg1.getValue(), is(outputFileName));
    }

    @Test
    public void testDownloadArtifactFromBucketSuccessWithRetry() {
        Throwable ex = S3Exception.builder().statusCode(400).message("Expected").build();
        GetObjectResponse response = GetObjectResponse.builder().build();
        CompletableFuture<GetObjectResponse> failure = CompletableFuture.failedFuture(ex);
        CompletableFuture<GetObjectResponse> success = CompletableFuture.completedFuture(response);
        Mockito.when(s3Client.getObject(any(Consumer.class), any(AsyncResponseTransformer.class)))
                .thenReturn(failure)
                .thenReturn(success);

        String artifactName = ModuleContextUtils.getArtifactName(moduleContext);
        String outputFileName = CURRENT_DIR + "/" + artifactName;

        artifactDownloader.downloadArtifactFromBucket(s3Client)
                .map(path -> {
                    assertThat(path.toString(), is(outputFileName));
                    return path;
                })
                .test()
                .awaitCount(1)
                .assertNoErrors();

        Mockito.verify(s3Client, Mockito.times(2)).getObject(any(Consumer.class), any(AsyncResponseTransformer.class));

        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> logArg0 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> logArg1 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> logArg2 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> logArg3 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Throwable> logEx = ArgumentCaptor.forClass(Throwable.class);

        // Verify "Downloading" log
        Mockito.verify(logger)
                .info(logMsg.capture(), logArg0.capture(), logArg1.capture(), logArg2.capture(), logArg3.capture());
        assertThat(logMsg.getValue(), is("Downloading {} artifact [{}:{}] to [{}]"));
        assertThat(logArg0.getValue().toString(), is("JAVA"));
        assertThat(logArg1.getValue(), is(ARTIFACT_BUCKET));
        assertThat(logArg2.getValue(), is(moduleContext.getJar()));
        assertThat(logArg3.getValue(), is(outputFileName));

        // Verify error log
        Mockito.verify(logger).error(logMsg.capture(), logEx.capture());
        String expected = String.format("Failed attempting download [%s:%s] to [%s], retrying %d/%d",
                ARTIFACT_BUCKET, moduleContext.getJar(), outputFileName, 1, MAX_DOWNLOAD_ATTEMPTS);
        assertThat(logMsg.getValue(), is(expected));
        assertThat(logEx.getValue(), is(ex));

        // Verify "Downloaded" log
        Mockito.verify(logger).info(logMsg.capture(), logArg0.capture(), logArg1.capture());
        assertThat(logMsg.getValue(), is("Downloaded [{}] to [{}]"));
        assertThat(logArg0.getValue().toString(), is(artifactName));
        assertThat(logArg1.getValue(), is(outputFileName));
    }

    @Test
    public void testDownloadArtifactFromBucketFailure() {
        Throwable ex = S3Exception.builder().statusCode(400).message("Expected").build();
        CompletableFuture<GetObjectResponse> failure = CompletableFuture.failedFuture(ex);
        Mockito.when(s3Client.getObject(any(Consumer.class), any(AsyncResponseTransformer.class)))
                .thenReturn(failure);

        artifactDownloader.downloadArtifactFromBucket(s3Client)
                .test()
                // awaitDone of MAX*4 seconds because maximumDelayInMilliseconds is 4000
                .awaitDone(MAX_DOWNLOAD_ATTEMPTS * 4, TimeUnit.SECONDS)
                .assertError(ex);

        Mockito.verify(s3Client, Mockito.times(MAX_DOWNLOAD_ATTEMPTS + 1))
                .getObject(any(Consumer.class), any(AsyncResponseTransformer.class));

        String artifactName = ModuleContextUtils.getArtifactName(moduleContext);
        String outputFileName = CURRENT_DIR + "/" + artifactName;

        ArgumentCaptor<String> logMsg = ArgumentCaptor.forClass(String.class);
        ArgumentCaptor<Object> logArg0 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> logArg1 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> logArg2 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Object> logArg3 = ArgumentCaptor.forClass(Object.class);
        ArgumentCaptor<Throwable> logEx = ArgumentCaptor.forClass(Throwable.class);

        // Verify "Downloading" log2
        Mockito.verify(logger)
                .info(logMsg.capture(), logArg0.capture(), logArg1.capture(), logArg2.capture(), logArg3.capture());
        assertThat(logMsg.getValue(), is("Downloading {} artifact [{}:{}] to [{}]"));
        assertThat(logArg0.getValue().toString(), is("JAVA"));
        assertThat(logArg1.getValue(), is(ARTIFACT_BUCKET));
        assertThat(logArg2.getValue(), is(moduleContext.getJar()));
        assertThat(logArg3.getValue(), is(outputFileName));

        // Verify error logs
        String attemptingPrefix = String.format("Failed attempting download [%s:%s] to [%s], retrying ",
                ARTIFACT_BUCKET, moduleContext.getJar(), outputFileName);
        String maxRetriesLog = String.format("Max retries attempting download [%s:%s] to [%s]",
                ARTIFACT_BUCKET, moduleContext.getJar(), outputFileName);
        String failedLog = String.format("Failed to download [%s]", artifactName);

        logMsg = ArgumentCaptor.forClass(String.class);
        Mockito.verify(logger, Mockito.times(MAX_DOWNLOAD_ATTEMPTS + 2))
                .error(logMsg.capture(), logEx.capture());
        List<String> errorLogs = logMsg.getAllValues();
        for (int i = 0; i < MAX_DOWNLOAD_ATTEMPTS; i++) {
            String msg = errorLogs.get(i);
            assertThat(msg, is(attemptingPrefix + (i + 1) + "/" + MAX_DOWNLOAD_ATTEMPTS));
        }
        assertThat(errorLogs.get(MAX_DOWNLOAD_ATTEMPTS), is(maxRetriesLog));
        assertThat(errorLogs.get(MAX_DOWNLOAD_ATTEMPTS + 1), is(failedLog));
    }
}
