package com.tracelink.dnp.kernel.deploy;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.kernel.utils.ModuleContextUtils;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.metrics.DefaultMetricRegistry;
import com.tracelink.dnp.utils.ExponentialRetryRx;
import com.tracelink.dnp.utils.RxUtils;
import io.reactivex.Single;
import software.amazon.awssdk.core.async.AsyncResponseTransformer;
import software.amazon.awssdk.services.s3.S3AsyncClient;

import java.io.File;
import java.nio.file.Path;

public class ArtifactDownloader {
    static final String CURRENT_DIR = System.getProperty("user.dir");
    static final int MAX_DOWNLOAD_ATTEMPTS = 5;

    private final String artifactBucket;
    private final ContextLogger logger;
    private final ModuleContext moduleContext;

    /**
     * Construct ArtifactDownloader.
     *
     * @param artifactBucket - S3 bucket that contains the artifacts
     * @param logger         - Context logger
     * @param moduleContext  - Module context
     */
    public ArtifactDownloader(String artifactBucket,
                              ContextLogger logger,
                              ModuleContext moduleContext) {

        this.artifactBucket = artifactBucket;
        this.logger = logger;
        this.moduleContext = moduleContext;
    }

    public ModuleContext getModuleContext() {
        return moduleContext;
    }

    /**
     * Download the artifact from S3.
     *
     * @param s3Client - S3 client to use
     * @return Absolute path of downloaded file
     */
    public Single<Path> downloadArtifactFromBucket(S3AsyncClient s3Client) {
        String artifact = ModuleContextUtils.getArtifactName(moduleContext);

        Single<String> downloadChain;
        File outputFile = new File(CURRENT_DIR + "/" + artifact);
        if (outputFile.exists()) {
            logger.info("File {} exists, skipping download", outputFile.getAbsolutePath());
            downloadChain = Single.fromCallable(outputFile::getAbsolutePath);
        } else {
            downloadChain = Single.fromCallable(() -> outputFile.getParentFile().mkdirs())
                    .flatMap(x -> getFile(s3Client, artifact, outputFile))
                    .doOnSuccess(file -> logger.info("Downloaded [{}] to [{}]",
                            artifact, file.getAbsolutePath()))
                    .doOnError(ex -> logger.error("Failed to download [" + artifact + "]", ex))
                    .map(File::getAbsolutePath);
        }

        return downloadChain.map(Path::of);
    }

    private Single<File> getFile(S3AsyncClient s3Client, String jarName, File outputFile) {
        String outputFilePath = outputFile.getAbsolutePath();
        logger.info("Downloading {} artifact [{}:{}] to [{}]",
                moduleContext.getModuleType(), artifactBucket, jarName, outputFilePath);

        ExponentialRetryRx retryRx = ExponentialRetryRx.builder()
                .withMaximumRetryCount(MAX_DOWNLOAD_ATTEMPTS)
                .withMaximumDelayInMilliseconds(4000)
                .withDoOnError((ex, count) -> {
                    String msg;
                    if (count < MAX_DOWNLOAD_ATTEMPTS) {
                        msg = String.format("Failed attempting download [%s:%s] to [%s], retrying %d/%d",
                                artifactBucket, jarName, outputFilePath, count + 1, MAX_DOWNLOAD_ATTEMPTS);
                    } else {
                        DefaultMetricRegistry.instance(moduleContext)
                                .counter(getClass(), "max_download_failures")
                                .increment();
                        msg = String.format("Max retries attempting download [%s:%s] to [%s]",
                                artifactBucket, jarName, outputFilePath);
                    }
                    logger.error(msg, ex);
                })
                .build();

        return Single.just(s3Client)
                .flatMap(cli -> RxUtils.fromFuture(
                        cli.getObject(builder -> builder.bucket(artifactBucket).key(jarName),
                                AsyncResponseTransformer.toFile(outputFile))))
                .retryWhen(retryRx)
                .map(resp -> outputFile);
    }
}
