package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Yaml;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.Charset;

import static com.tracelink.dnp.sdk.context.ModuleContext.getModuleContext;

public class AwsClientConfigRegistry {

    private static AwsConfigSchema awsConfig = null;
    private static AwsClientConfiguration clientConfig = null;

    /**
     * Get client if not exist create a new one
     * @param contextLogger Logger to use with registry
     * @return TLAWsclient
     */
    public static AwsClientConfiguration getConfig(ContextLogger contextLogger) {
        if (awsConfig == null) {
            registerAwsConfig(contextLogger)
                    .onSuccess(config -> awsConfig = config);
            clientConfig = loadClientConfig(contextLogger);
        }

        // Weird corner case?
        if (clientConfig == null) {
            clientConfig = loadClientConfig(contextLogger);
        }

        return clientConfig;
    }

    private static AwsClientConfiguration loadClientConfig(ContextLogger contextLogger) {
        return Try.of(() -> AwsClientConfiguration.builder()
                    .withAwsConfig(awsConfig)
                    .withContextLogger(contextLogger)
                    .build())
                    .onFailure(throwable -> contextLogger.error("Failed to get AWS Client Configuration"))
                    .get();
    }

    private static Try<AwsConfigSchema> registerAwsConfig(ContextLogger contextLogger) {
        return getModuleContext()
                .map(ModuleContext::getAws)
                .filter(StringUtils::isNotEmpty)
                .recoverWith(throwable -> getDefaultAwsConfig())
                .onSuccess(config -> contextLogger.info("AWS Client Configuration: " + config))
                .onFailure(throwable -> contextLogger.error("Failed to getAWS Client Configuration"))
                .flatMap(config -> Yaml.decodeValue(config, AwsConfigSchema.class));
    }

    private static Try<String> getDefaultAwsConfig() {
        return Try.of(() -> AwsClientConfigRegistry.class.getResourceAsStream("/default-s3-config.json"))
                .mapTry(resourceStream -> {
                    String result = IOUtils.toString(resourceStream, Charset.defaultCharset());
                    // close stream to prevent leak
                    resourceStream.close();
                    return result;
                })
                .recover(e -> "");
    }
}
