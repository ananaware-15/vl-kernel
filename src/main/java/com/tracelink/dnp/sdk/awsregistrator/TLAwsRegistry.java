package com.tracelink.dnp.sdk.awsregistrator;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.awsregistrator.models.AwsConfig;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Yaml;
import io.reactivex.*;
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
    public static Try<TLAwsConfiguration> getConfig(ContextLogger contextLogger) {
        if (awsConfig == null) {
            registerAwsConfig()
                    .onSuccess(config -> awsConfig = config);
        }

        return Try.of(() -> TLAwsConfiguration.builder(contextLogger)
                .withAwsConfig(awsConfig)
                .build());
    }

    public static Single<TLAwsConfiguration> getConfigRx(ContextLogger contextLogger) {
        if (awsConfig == null) {
            registerAwsConfig()
                    .onSuccess(config -> awsConfig = config);
        }

        return Single.fromCallable(() -> TLAwsConfiguration.builder(contextLogger)
                .withAwsConfig(awsConfig)
                .build());
    }

    private static Try<AwsConfig> registerAwsConfig() {
        return getModuleContext()
                .map(ModuleContext::getAws)
                .filter(StringUtils::isNotEmpty)
                .recoverWith(e -> getDefaultAwsConfig())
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
