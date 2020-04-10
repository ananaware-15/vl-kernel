package com.tracelink.dnp.sdk.awsclient;

import com.tracelink.dnp.api.context.AWSClient;
import com.tracelink.dnp.api.context.S3Client;
import com.tracelink.dnp.api.context.S3ClientRx;
import com.tracelink.dnp.api.context.SQSClient;
import com.tracelink.dnp.api.context.SQSSubscriber;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.awsclient.models.AwsConfig;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Yaml;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.Charset;

import static com.tracelink.dnp.sdk.context.ModuleContext.getModuleContext;

public class TLAwsRegistry {

    private static AwsConfig awsConfig = null;

    /**
     * Get client if not exist create a new one
     * @param contextLogger Logger to use with registry
     * @return TLAWsclient
     */
    public static Try<TLAwsClient> getClient(ContextLogger contextLogger) {
        if (awsConfig == null) {
            registerAwsConfig(contextLogger)
                    .onSuccess(config -> awsConfig = config);
        }

        return Try.of(() -> TLAwsClient.builder().withAwsConfig(awsConfig).withContextLogger(contextLogger).build())
                .onSuccess(tlAwsClient -> contextLogger.info("Instantiated TLAwsClient"))
                .onFailure(throwable -> contextLogger.error("Failed to instantiate TLAwsClient"));
    }

    private static Try<AwsConfig> registerAwsConfig(ContextLogger contextLogger) {
        return getModuleContext()
                .map(ModuleContext::getAws)
                .filter(StringUtils::isNotEmpty)
                .recoverWith(throwable -> getDefaultAwsConfig())
                .onSuccess(config -> contextLogger.info("TLAwsClient configuration: " + config))
                .onFailure(throwable -> contextLogger.error("Failed to get TLAwsClient Configuration"))
                .flatMap(config -> Yaml.decodeValue(config, AwsConfig.class));
    }

    private static Try<String> getDefaultAwsConfig() {
        return Try.of(() -> TLAwsRegistry.class.getResourceAsStream("/default-s3-config.json"))
                .mapTry(resourceStream -> {
                    String result = IOUtils.toString(resourceStream, Charset.defaultCharset());
                    // close stream to prevent leak
                    resourceStream.close();
                    return result;
                })
                .recover(e -> "");
    }
}
