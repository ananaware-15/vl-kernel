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
import io.reactivex.Single;
import org.apache.commons.io.IOUtils;
import org.apache.commons.lang3.StringUtils;

import java.nio.charset.Charset;

import static com.tracelink.dnp.sdk.context.ModuleContext.getModuleContext;

public class TLAwsRegistry implements AWSClient {

    private static AwsConfig awsConfig = null;

    /**
     * Get client if not exist create a new one
     * @param contextLogger Logger to use with registry
     * @return TLAWsclient
     */
    public static Try<TLAwsClient> getClient(ContextLogger contextLogger) {
        if (awsConfig == null) {
            registerAwsConfig()
                    .onSuccess(config -> awsConfig = config);
        }

        return Try.of(() -> TLAwsClient.builder().withAwsConfig(awsConfig).build());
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

    @Override
    public S3Client s3Client() {
        return null;
    }

    @Override
    public SQSClient sqsClient() {
        return null;
    }

    @Override
    public S3ClientRx s3ClientRx() {
        return null;
    }

    @Override
    public SQSSubscriber sqsSubscriber() {
        return null;
    }
}
