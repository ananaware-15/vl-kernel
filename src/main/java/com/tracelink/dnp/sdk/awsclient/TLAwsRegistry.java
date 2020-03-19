package com.tracelink.dnp.sdk.awsclient;

import com.tracelink.dnp.sdk.awsclient.models.AwsConfig;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Yaml;
import io.reactivex.Maybe;
import io.reactivex.Single;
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
    public static Single<TLAwsClient> getClient() {
        if (awsClient == null) {
            return registerAwsClient()
                    .doOnSuccess(client -> awsClient = client);
        }
        return Single.just(awsClient);
    }

    private static Single<TLAwsClient> registerAwsClient() {
        return getModuleContext()
                .map(ModuleContext::getAws)
                .filter(StringUtils::isNotEmpty)
                .onErrorResumeNext(getDefaultAwsConfig())
                .toSingle()
                .doOnSuccess(config -> logger.info("TLAwsClient config details: " + config))
                .flatMap(config -> Yaml.decodeValue(config, AwsConfig.class)
                        .map(Single::just)
                        .getOrElseGet(Single::error))
                .map(awsConfig -> TLAwsClient.builder()
                        .withAwsConfig(awsConfig)
                        .build())
                .doOnSuccess(ign -> logger.info("Created TLAwsClient"))
                .doOnError(e -> logger.error("Failed to create TLAwsClient", e));
    }

    private static Maybe<String> getDefaultAwsConfig() {
        logger.debug("Creating TLAwsClient with default settings");
        return Maybe.just(TLAwsRegistry.class.getResourceAsStream("/default-s3-config.json"))
                .map(resourceStream -> {
                    String result = IOUtils.toString(resourceStream, Charset.defaultCharset());
                    // close stream to prevent leak
                    resourceStream.close();
                    return result;
                })
                .onErrorReturn(ign -> "");
    }
}
