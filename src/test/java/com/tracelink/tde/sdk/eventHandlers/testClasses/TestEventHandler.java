package com.tracelink.tde.sdk.eventHandlers.testClasses;


import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.annotation.TLHandler;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloSchema;
import com.tracelink.tde.sdk.awsclient.TLAwsClient;
import com.tracelink.tde.sdk.awsclient.TLAwsRegistry;
import com.tracelink.tde.sdk.awsclient.models.AwsConfig;
import com.tracelink.tde.sdk.exceptions.InternalException;
import io.vertx.core.json.DecodeException;
import io.vertx.core.json.Json;
import org.apache.commons.io.IOUtils;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;

import java.nio.charset.Charset;
import java.util.List;

@TLHandler(
        input = "demo:hello-request:v1",
        output = "app1:testSchema-response:v1"
)
public class TestEventHandler extends TLEventHandler<HelloSchema, HelloResponseSchema> {

    protected void registerAwsClient() {
        var is = TestEventHandler.class.getResourceAsStream("/default-s3-config.json");
        Try.of(() -> IOUtils.toString(is, Charset.defaultCharset()))
                .mapTry(json -> Json.decodeValue(json, AwsConfig.class))
                .map(awsConfig -> {
                    try {
                        return TLAwsClient.builder().withAwsConfig(awsConfig).build();
                    } catch (InternalException e) {
                        throw new RuntimeException(e);
                    }
                })
                .onSuccess(TLAwsRegistry::setAwsClient)
                .onFailure(e -> logger.error("Failed to create aws client", e));
    }

    public void preRegister(Context context)  {
        registerAwsClient();
        System.out.println("In Preregister");
    }

    public HelloResponseSchema processEvent(Context context, HelloSchema inputMessage) throws HttpCodedException{
        final HelloResponseSchema helloResponseSchema = new HelloResponseSchema();
        System.out.println("Have a message");
        helloResponseSchema.setMessage("Hello: " + inputMessage.getMessage() );
        return helloResponseSchema;
    }

    public void preDestroy(Context context) {
        System.out.println("In Predestroy");
    }
}

