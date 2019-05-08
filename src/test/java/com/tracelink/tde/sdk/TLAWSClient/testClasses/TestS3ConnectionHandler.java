package com.tracelink.tde.sdk.TLAWSClient.testClasses;


import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.context.Context;
import com.tracelink.tde.api.exceptions.HttpCodedException;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloSchema;
import software.amazon.awssdk.services.s3.model.ListBucketsResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;

import java.util.List;
import java.util.Optional;

@com.tracelink.tde.api.annotation.TLHandler(
        input = "demo:hello-request:v1",
        output = "app1:testSchema-response:v1"
)
public class TestS3ConnectionHandler extends TLEventHandler<HelloSchema, HelloResponseSchema> {

    public void preRegister(Context context) {
        System.out.println("In Preregister");
    }

    public HelloResponseSchema processEvent(Context context, HelloSchema inputMessage) throws HttpCodedException {
        System.out.println("Have a message");
        final HelloResponseSchema helloResponseSchema = new HelloResponseSchema();

        ListBucketsResponse listObjectsV2Response = context.client().awsClient().s3Client().getS3Client().listBuckets();
        helloResponseSchema.setMessage(String.valueOf(listObjectsV2Response.buckets().stream()
                .anyMatch(record -> record.name().equals("silver-dsnp"))));
        return helloResponseSchema;
    }

    public void preDestroy(Context context) {
        System.out.println("In Predestroy");
    }
}
