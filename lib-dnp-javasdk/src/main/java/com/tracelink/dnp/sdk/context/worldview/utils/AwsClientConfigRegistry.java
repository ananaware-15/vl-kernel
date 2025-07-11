package com.tracelink.dnp.sdk.context.worldview.utils;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Yaml;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;

import java.io.InputStream;
import java.nio.charset.Charset;

public class AwsClientConfigRegistry {

    private static AwsConfigSchema awsConfig = null;
    private static AwsClientConfiguration clientConfig = null;

    /**
     * Get client if not exist create a new one.
     *
     * @param contextLogger Shared Logger {@link ContextLogger}
     * @param moduleContext Module context {@link ModuleContext}
     * @return AwsClientConfiguration
     */
    public static synchronized AwsClientConfiguration getConfig(ContextLogger contextLogger,
                                                                ModuleContext moduleContext) {
        if (awsConfig == null) {
            contextLogger.debug("Registering AWS Configuration - {}", moduleContext.getModuleName());
            registerAwsConfig(contextLogger, moduleContext)
                    .onSuccess(config -> awsConfig = config);
            contextLogger.trace("Creating New AWS ClientConfiguration");
            clientConfig = loadClientConfig(contextLogger);
        }

        // Weird corner case?
        if (clientConfig == null) {
            contextLogger.trace("Creating New AWS ClientConfiguration");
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

    private static Try<AwsConfigSchema> registerAwsConfig(ContextLogger contextLogger, ModuleContext moduleContext) {
        return Try.ofNullable(moduleContext)
                .map(ModuleContext::getAws)
                .filter(StringUtils::isNotEmpty)
                .recoverWith(throwable -> getDefaultAwsConfig())
                .onSuccess(config -> contextLogger.info("AWS Client Configuration: " + config))
                .onFailure(throwable -> contextLogger.error("Failed to load AWS Client Configuration"))
                .flatMap(config -> Yaml.decodeValue(config, AwsConfigSchema.class))
                .onSuccess(resp -> contextLogger.info("Decoded Value: " + resp.getSocketTimeout()))
                .onFailure(throwable -> contextLogger.error("Failed to decode AWS Client Configuration"));
    }

    private static Try<String> getDefaultAwsConfig() {
        return Try.of(() -> {
            try (InputStream resourceStream =
                         AwsClientConfigRegistry.class.getResourceAsStream("/default-s3-config.json")) {
                return  IOUtils.toString(resourceStream, Charset.defaultCharset());
            }
        }).recover(e -> "");
    }
}
