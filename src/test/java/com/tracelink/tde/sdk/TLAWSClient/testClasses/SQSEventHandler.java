package com.tracelink.tde.sdk.TLAWSClient.testClasses;


import com.tracelink.tde.api.TLEventHandler;
import com.tracelink.tde.api.context.Context;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloResponseSchema;
import com.tracelink.tde.sdk.annotations.testCases.schema.HelloSchema;
import com.tracelink.tde.sdk.eventHandlers.testClasses.SQSEvent;
import com.tracelink.tde.sdk.eventHandlers.testClasses.SQSMessageRecord;
import io.vertx.core.json.Json;
import org.apache.commons.lang3.StringUtils;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;

import java.util.List;
import java.util.Optional;
import java.util.function.Function;

@com.tracelink.tde.api.annotation.TLHandler(
        input = "demo:sqs-hello:v1",
        output = "demo:sqs-hello-response:v1"
)
public class SQSEventHandler extends TLEventHandler<HelloSchema, HelloResponseSchema> {

    public void preRegister(Context context) {

    }

    public HelloResponseSchema processEvent(Context context, HelloSchema inputMessage) {
        System.out.println("Have a message");
        final HelloResponseSchema helloResponseSchema = new HelloResponseSchema();

        var requestQueueName = "tiger-team-codepipeline-queue";
        var requestQueueUrl = "https://sqs.us-east-1.amazonaws.com/784305890469/tiger-team-codepipeline-queue";

        ReceiveMessageRequest receiveMessageRequest = ReceiveMessageRequest.builder()
                .queueUrl(requestQueueUrl)
                .maxNumberOfMessages(10)
                .waitTimeSeconds(1)
                .build();

        List<Message> sqsMessageList = context.client().awsClient().sqsClient()
                .getMessagesFromSQS(receiveMessageRequest, 1);

        String body;
        Try<Boolean> deleteEvent = null;
        for (Message message : sqsMessageList) {
            body = Optional.ofNullable(message.body()).map(String::toString).orElse("");
            String finalBody = body;
            deleteEvent = Try.of(() -> Json.decodeValue(finalBody, SQSEvent.class))
                    .map(this::processMessage);
            helloResponseSchema.setMessage(String.valueOf(deleteEvent.get()));
            return helloResponseSchema;
        }
        return helloResponseSchema;

    }

    private boolean processMessage(SQSEvent event) {
        boolean deleteMessage = true;
        String jar;
        for (SQSMessageRecord record : event.getRecords()) {
           if(record.getEventName().contains("Copy")) {
               deleteMessage  = true;
           }
        }
        return deleteMessage;
    }

    public void preDestroy(Context context) {
    }
}
