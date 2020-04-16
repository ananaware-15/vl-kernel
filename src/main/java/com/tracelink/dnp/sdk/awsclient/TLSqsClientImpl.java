package com.tracelink.dnp.sdk.awsclient;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.Lists;
import com.tracelink.dnp.api.context.SQSClient;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.utils.functional.Try;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.awscore.exception.AwsServiceException;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.CreateQueueRequest;
import software.amazon.awssdk.services.sqs.model.CreateQueueResponse;
import software.amazon.awssdk.services.sqs.model.DeleteMessageRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueAttributesRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueAttributesResponse;
import software.amazon.awssdk.services.sqs.model.GetQueueUrlRequest;
import software.amazon.awssdk.services.sqs.model.InvalidAttributeNameException;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;
import software.amazon.awssdk.services.sqs.model.QueueDeletedRecentlyException;
import software.amazon.awssdk.services.sqs.model.QueueDoesNotExistException;
import software.amazon.awssdk.services.sqs.model.QueueNameExistsException;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageRequest;
import software.amazon.awssdk.services.sqs.model.SetQueueAttributesRequest;
import software.amazon.awssdk.services.sqs.model.SetQueueAttributesResponse;

import java.io.IOException;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

@Deprecated
public class TLSqsClientImpl implements SQSClient {

    private DefaultCredentialsProvider credentialsProvider;
    private ClientOverrideConfiguration clientConfiguration;
    private Region regions;
    private SqsClient sqsClient;
    private ContextLogger contextLogger;

    /**
     * SQS Client.
     *
     * @param credentialsProvider - AWS credentials
     * @param clientConfiguration - Client configuration
     * @param region - Region which SQS operates
     * @param contextLogger - the logger
     */
    public TLSqsClientImpl(DefaultCredentialsProvider credentialsProvider,
                           ClientOverrideConfiguration clientConfiguration, Region region,
                           ContextLogger contextLogger) {

        this.credentialsProvider = credentialsProvider;
        this.clientConfiguration = clientConfiguration;
        this.contextLogger = contextLogger;
        this.sqsClient = SqsClient.builder()
                .credentialsProvider(credentialsProvider)
                .overrideConfiguration(clientConfiguration)
                .region(region)
                .build();
    }

    /**
     * Verify that queue has been created successfully. If not retry specified number of times.
     *
     * @param queueName - Name of queue to create.
     * @param retries - Number of times to retry if creation fails.
     * @throws Exception - On error
     */
    @Override
    public void verifyQueueExists(String queueName, int retries) {
        GetQueueUrlRequest getQueueUrlRequest = GetQueueUrlRequest.builder()
                .queueName(queueName).build();
        try {
            sqsClient.getQueueUrl(getQueueUrlRequest).queueUrl();
        } catch (QueueDoesNotExistException qdnee) {
            if (retries == 0) {
                throw qdnee;
            } else {
                Try.run(() -> Thread.sleep(5000L));
                verifyQueueExists(queueName, retries - 1);
            }
        } catch (Exception e) {
            throw e;
        }
    }

    /**
     * Get SQS queue's URL
     * @param queueName - Name of queue
     * @param retries   - Number of times to retry if fails
     * @return  Exception - On error
     */
    @Override
    public String getQueueUrl(String queueName, int retries) {
        GetQueueUrlRequest getQueueUrlRequest = GetQueueUrlRequest.builder()
                .queueName(queueName).build();
        try {
            String queueUrl = sqsClient.getQueueUrl(getQueueUrlRequest).queueUrl();
            return queueUrl;
        } catch (QueueDoesNotExistException qdnee) {
            if (retries == 0) {
                throw qdnee;
            } else {
                Try.run(() -> Thread.sleep(5000L));
                return getQueueUrl(queueName, retries - 1);
            }
        } catch (Exception e) {
            throw e;
        }
    }

    /**
     * Deletes a message by receipt handle from a queue.
     *
     * @param queueUrl - Queue to delete message from.
     * @param receiptHandle - Receipt handle to identify message for deletion
     */
    @Override
    public void deleteMessageFromSQS(String queueUrl, String receiptHandle) {
        DeleteMessageRequest deleteMessageRequest = DeleteMessageRequest.builder()
                .queueUrl(queueUrl)
                .receiptHandle(receiptHandle)
                .build();

        sqsClient.deleteMessage(deleteMessageRequest);
    }

    /**
     * Puts a message on an SQS queue.
     *
     * @param sendMessageRequest - Message send to SQS
     */
    @Override
    public void sendMessageToSQS(SendMessageRequest sendMessageRequest) {
        sqsClient.sendMessage(sendMessageRequest);
    }

    /**
     * Long poll call to get messages from SQS. Will retry specified number of times. 30 second breaks betweem retries.
     *
     * @param requestQueueRequest - Receive message request
     * @param retries - Number of times to retry message get
     * @return List of messages found on queue. Empty if none found.
     */
    @Override
    public List<Message> getMessagesFromSQS(ReceiveMessageRequest requestQueueRequest, int retries) {
        List<Message> sqsMessageList = new ArrayList<>();
        do {
            try {
                if (requestQueueRequest.messageAttributeNames().size() <= 0) {
                    requestQueueRequest = requestQueueRequest.toBuilder()
                        .messageAttributeNames(Lists.newArrayList("All"))
                        .build();
                }
                sqsMessageList = sqsClient.receiveMessage(requestQueueRequest).messages();
                retries = 0;
            } catch (AwsServiceException | SdkClientException ace) {
                contextLogger.error("*** Error: " + ace.getMessage() + ". Check network connections.", ace);
                retries = retries - 1;
                try {
                    Thread.sleep(30000); // Try again in a 30 seconds
                } catch (InterruptedException ie) {
                    contextLogger.error("Error in sleeping between retries", ie);
                }
            }
        } while (retries != 0);

        return sqsMessageList;
    }

    /**
     * Creates a new getDefaultConfiguration or FIFO queue or returns the URL of an existing queue.
     * You can pass one or more attributes
     * in the request.
     *
     * @param createQueueRequest Request object containing queue options
     * @return Result of the CreateQueue operation returned by the service.
     * @throws QueueDeletedRecentlyException
     *         You must wait 60 seconds after deleting a queue before you can create another one with the same name.
     * @throws QueueNameExistsException
     *         A queue already exists with this name. Amazon SQS returns this error only if the request includes
     *         attributes whose values differ from those of the existing queue.
     */
    @Override
    public CreateQueueResponse createQueue(CreateQueueRequest createQueueRequest) {
        return sqsClient.createQueue(createQueueRequest);
    }

    /**
     * Simplified method form for invoking the CreateQueue operation.
     *
     * @return Result of the CreateQueue operation returned by the service.
     * @throws QueueDeletedRecentlyException
     *         You must wait 60 seconds after deleting a queue before you can create another one with the same name.
     * @throws QueueNameExistsException
     *         A queue already exists with this name. Amazon SQS returns this error only if the request includes
     *         attributes whose values differ from those of the existing queue.
     */
    @Override
    public CreateQueueResponse createQueue(String queueName) {
        CreateQueueRequest request = CreateQueueRequest.builder()
                .queueName(queueName)
                .build();
        return sqsClient.createQueue(request);
    }

    /**
     * Sets the value of one or more queue attributes. When you change a queue's attributes, the change can take up to
     * 60 seconds for most of the attributes to propagate throughout the Amazon SQS system. Changes made to the
     * <code>MessageRetentionPeriod</code> attribute can take up to 15 minutes. In the future, new attributes might
     * be added. If you write code that calls this action, we recommend that you structure your code so that it can
     * handle new attributes gracefully.
     *
     * @param setQueueAttributesRequest - data type with queue attributes
     * @return Result of the SetQueueAttributes operation returned by the service.
     * @throws InvalidAttributeNameException
     *         The attribute referred to doesn't exist.
     */
    @Override
    public SetQueueAttributesResponse setQueueAttributes(SetQueueAttributesRequest setQueueAttributesRequest) {
        return sqsClient.setQueueAttributes(setQueueAttributesRequest);
    }

    /**
     * Simplified method form for invoking the SetQueueAttributes operation.
     *
     * @param queueUrl - url of queue to set
     * @param attributes - attributes of queue to set
     * @return Result of the SetQueueAttributes operation returned by the service.
     * @throws InvalidAttributeNameException
     *         The attribute referred to doesn't exist.
     */
    @Override
    public SetQueueAttributesResponse setQueueAttributes(String queueUrl, Map<QueueAttributeName, String> attributes) {
        SetQueueAttributesRequest request = SetQueueAttributesRequest.builder()
                .queueUrl(queueUrl)
                .attributes(attributes)
                .build();
        return sqsClient.setQueueAttributes(request);
    }

    /**
     * Gets attributes for the specified queue.
     *
     * @param getQueueAttributesRequest - request for attributes
     * @return Result of the GetQueueAttributes operation returned by the service.
     * @throws InvalidAttributeNameException
     *         The attribute referred to doesn't exist.
     */
    @Override
    public GetQueueAttributesResponse getQueueAttributes(GetQueueAttributesRequest getQueueAttributesRequest) {
        return sqsClient.getQueueAttributes(getQueueAttributesRequest);
    }

    /**
     * Simplified method form for invoking the GetQueueAttributes operation.
     *
     * @param queueUrl - queue to request for attributes
     * @param attributeNames - list of attributes to get for the queue
     * @return Result of the GetQueueAttributes operation returned by the service.
     * @throws InvalidAttributeNameException
     *         The attribute referred to doesn't exist.
     */
    @Override
    public GetQueueAttributesResponse getQueueAttributes(String queueUrl, List<QueueAttributeName> attributeNames) {
        GetQueueAttributesRequest request = GetQueueAttributesRequest.builder()
                .queueUrl(queueUrl)
                .attributeNames(attributeNames)
                .build();
        return sqsClient.getQueueAttributes(request);
    }

    @Override
    public SqsClient getSqsClient() {
        return sqsClient;
    }

    /**
     * Get the JSON string that's contained within the message body.
     *
     * @param message SQS message  with which to extract the message details
     * @return JSON String representing the message, if found
     */
    @Override
    public Optional<String> getInnerMessageBodyFromSQSMessage(Message message) {
        Optional<String> innerMessage = Optional.empty();
        try {
            if (message != null) {
                String messageBody = message.body();
                ObjectMapper mapper = new ObjectMapper();
                HashMap bodyMap = mapper.readValue(messageBody, HashMap.class);
                Object messageObject = bodyMap.get("Message");
                if (messageObject instanceof String) {
                    HashMap messageMap = mapper.readValue((String)messageObject, HashMap.class);
                    if (messageMap != null) {
                        innerMessage = Optional.of(mapper.writeValueAsString(messageMap));
                    }
                } else {
                    innerMessage = Optional.of(mapper.writeValueAsString(messageObject));
                }

            }
        } catch (IOException ioe) {
            contextLogger.error("*** Error trying to get 'Message' from: " + message.toString(), ioe);
        }
        return innerMessage;
    }
}
