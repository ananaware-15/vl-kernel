package com.tracelink.dnp.sdk.awsclient;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.awsclient.models.AwsConfig;
import com.tracelink.dnp.sdk.context.ApplicationContext;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.Yaml;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.Charset;

@Deprecated
public class TLAwsRegistry {

    private static AwsConfig awsConfig = null;

    /**
     * Get client if not exist create a new one
     * @param contextLogger Logger to use with registry
     * @param moduleContext module context
     * @return TLAWsclient
     */
    public static synchronized Try<TLAwsClient> getClient(ContextLogger contextLogger, ModuleContext moduleContext) {
        if (awsConfig == null) {
            contextLogger.debug("Registering AWS Configuration - {}", moduleContext.getModuleName());
            registerAwsConfig(contextLogger)
                    .onSuccess(config -> awsConfig = config);
        }

        return Try.of(() ->
                TLAwsClient.builder()
                        .withAwsConfig(awsConfig)
                        .withContextLogger(contextLogger)
                        .withModuleContext(moduleContext)
                        .build())
                .onSuccess(tlAwsClient -> contextLogger.trace("Instantiated TLAwsClient"))
                .onFailure(ex -> contextLogger.error("Failed to instantiate TLAwsClient", ex));
    }

    private static Try<AwsConfig> registerAwsConfig(ContextLogger contextLogger) {
        return ApplicationContext.get()
                .map(ModuleContext::getAws)
                .filter(StringUtils::isNotEmpty)
                .recoverWith(throwable -> getDefaultAwsConfig())
                .onSuccess(config -> contextLogger.trace("TLAwsClient configuration: " + config))
                .flatMap(config -> Yaml.decodeValue(config, AwsConfig.class)
                        .recoverWith(ex -> Json.IMPL.decodeValueRelaxed(config, AwsConfig.class)))
                .onFailure(ex -> contextLogger.error("Failed to get TLAwsClient Configuration", ex));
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
