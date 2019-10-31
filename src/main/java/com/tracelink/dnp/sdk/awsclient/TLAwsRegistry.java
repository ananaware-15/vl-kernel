package com.tracelink.dnp.sdk.awsclient;

import com.tracelink.dnp.sdk.awsclient.models.AwsConfig;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Yaml;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.charset.Charset;

import static com.tracelink.dnp.sdk.context.ModuleContext.getModuleContext;

public class TLAwsRegistry {

    private static TLAwsClient awsClient = null;
    private static Logger logger = LoggerFactory.getLogger(TLAwsRegistry.class);

    /**
     * Get client if not exist create a new one
     * @return TLAWsclient
     */
    public static TLAwsClient getClient() {
        if (awsClient == null) {
            registerAwsClient()
                    .onSuccess(client -> awsClient = client);
            return awsClient;
        }
        return awsClient;
    }

    private static Try<TLAwsClient> registerAwsClient() {
        return getModuleContext()
                .map(ModuleContext::getAws)
                .filter(StringUtils::isNotEmpty)
                .recover(ex -> getDefaultAwsConfig())
                .onSuccess(config -> logger.info("Got AWS config: " + config))
                .flatMap(config -> Yaml.decodeValue(config, AwsConfig.class))
                .mapTry(awsConfig -> TLAwsClient.builder()
                        .withAwsConfig(awsConfig)
                        .build())
                .onSuccess(ign -> logger.info("Created TLAwsClient"))
                .onFailure(e -> logger.error("Failed to create aws client", e));
    }

    private static String getDefaultAwsConfig() {
        var is = TLAwsRegistry.class.getResourceAsStream("/default-s3-config.json");
        return Try.of(() -> IOUtils.toString(is, Charset.defaultCharset()))
                .orElse("");
    }
}
