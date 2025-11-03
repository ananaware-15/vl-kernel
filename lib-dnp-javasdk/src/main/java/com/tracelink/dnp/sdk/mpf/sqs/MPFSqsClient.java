/*
 * Copyright (C) 2025. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.sqs;

import com.google.common.collect.Maps;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.ActionFetchAppMessageInfoMessagePipelineTypeDef;
import com.tracelink.dnp.pojos.applicationmanager.fetchappmessageinforesponsev6.MpfSqsConfigurationTypeDefinition;
import com.tracelink.dnp.sdk.config.MPFConfigRetriever;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.context.worldview.common.MPFBatchMetricRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfigRegistry;
import com.tracelink.dnp.sdk.context.worldview.utils.AwsClientConfiguration;
import com.tracelink.dnp.sdk.metrics.MetricRegistry;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline;
import com.tracelink.dnp.sdk.mpf.consume.TLMessagePipelineManager;
import com.tracelink.dnp.sdk.utils.EnvironmentUtils;
import com.tracelink.dnp.sdk.utils.PropertiesUtils;
import com.tracelink.dnp.utils.DnpUtils;
import com.tracelink.dnp.utils.RxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import io.reactivex.Observable;
import io.reactivex.Single;
import io.reactivex.exceptions.CompositeException;
import io.vertx.kafka.client.consumer.impl.KafkaConsumerRecordImpl;
import io.vertx.reactivex.kafka.client.consumer.KafkaConsumerRecord;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.BooleanUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import software.amazon.awssdk.awscore.exception.AwsErrorDetails;
import software.amazon.awssdk.services.sqs.SqsAsyncClient;
import software.amazon.awssdk.services.sqs.model.BatchResultErrorEntry;
import software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityBatchRequest;
import software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityBatchRequestEntry;
import software.amazon.awssdk.services.sqs.model.ChangeMessageVisibilityBatchResponse;
import software.amazon.awssdk.services.sqs.model.CreateQueueRequest;
import software.amazon.awssdk.services.sqs.model.CreateQueueResponse;
import software.amazon.awssdk.services.sqs.model.DeleteMessageBatchRequest;
import software.amazon.awssdk.services.sqs.model.DeleteMessageBatchRequestEntry;
import software.amazon.awssdk.services.sqs.model.DeleteMessageBatchResponse;
import software.amazon.awssdk.services.sqs.model.GetQueueAttributesRequest;
import software.amazon.awssdk.services.sqs.model.GetQueueAttributesResponse;
import software.amazon.awssdk.services.sqs.model.ListQueuesRequest;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageRequest;
import software.amazon.awssdk.services.sqs.model.ReceiveMessageResponse;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequest;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchRequestEntry;
import software.amazon.awssdk.services.sqs.model.SendMessageBatchResponse;
import software.amazon.awssdk.services.sqs.model.SetQueueAttributesRequest;
import software.amazon.awssdk.services.sqs.model.SqsException;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.INITIAL_DELAY_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.MESSAGE_ID_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.QUEUE_URL_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.RECEIPT_HANDLE_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.RECEIVE_COUNT_HEADER;
import static com.tracelink.dnp.sdk.mpf.consume.TLMessagePipeline.SQS_THROTTLING_ERROR_ENCOUNTERED_HEADER;
import static com.tracelink.dnp.sdk.mpf.kafka.MPFKafkaConsumer.doesConsumerRecordContainHeader;
import static com.tracelink.dnp.sdk.mpf.utils.MessageUtils.trimLicensePlateIfNeeded;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.SQS_MESSAGE_ERROR_COUNTER;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.SQS_MESSAGE_RETRY_COUNT_TAG;
import static com.tracelink.dnp.sdk.mpf.utils.MetricUtils.SQS_MESSAGE_SUCCESS_COUNTER;

/**
 * Class to interact with MPF SQS queues. Disabled when running locally.
 * <p>
 * Created 11Jan2024
 *
 * @author jpowell
 */
public class MPFSqsClient {
    private static final ConcurrentMap<AwsClientConfiguration, SqsAsyncClient> SQS_MAP = Maps.newConcurrentMap();

    static final String MESSAGE_RETENTION_PERIOD_SEC = "1209600";
    static final int DELAY_SECONDS_MAX = 900;
    static final int VISIBILITY_TIMEOUT_SEC_MAX = 43200;
    static final int RECEIVE_MESSAGE_WAIT_TIME_SECONDS_MAX = 20;
    public static final int MPF_SQS_RETRIES_DEFAULT = 3;
    static final int MPF_SQS_INITIAL_DELAY_SECONDS_DEFAULT = 10;
    static final long MPF_SQS_POLL_INTERVAL_MS_DEFAULT = 10000L;
    static final int MPF_SQS_RESUME_AFTER_EMPTY_POLLS_DEFAULT = 5;
    private static final int MPF_SQS_DELAY_MULTIPLIER = 2;
    public static final int MAX_SQS_BATCH_REQUEST_SIZE = 10;
    public static final int REQUEST_TOO_LARGE_STATUS_CODE = 413;
    public static final int MAX_SQS_MESSAGE_BATCH_SIZE = 1_000_000;

    private static final int LIST_QUEUES_MAX_RESULTS = 1000;

    static final String TAG_ENVIRONMENT = "tl:dnp:environment";
    static final String TAG_CLUSTER = "tl:prefix";
    static final String TAG_APPNAME = "appName";
    static final String MAX_RECEIVE_COUNT_KEY = "maxReceiveCount";
    static final String DEAD_LETTER_TARGET_ARN_KEY = "deadLetterTargetArn";

    static final String SQS_DLQ_NAME_SUFFIX = "-dlq";
    private static final String SQS_URL_DELIMITER = "/";

    private final TLMessagePipelineManager tlMessagePipelineManager;
    private final SqsAsyncClient sqsClient;
    private String sqsQueueUrl;
    private MetricRegistry metricRegistry;
    private String sqsDlqUrl;


    /**
     * Constructor for MPFSqsClient.
     *
     * @param tlMessagePipelineManager Message pipeline manager for app using the client.
     */
    public MPFSqsClient(TLMessagePipelineManager tlMessagePipelineManager) {
        this.tlMessagePipelineManager = tlMessagePipelineManager;
        AwsClientConfiguration awsClientConfiguration = AwsClientConfigRegistry.getConfig(
                tlMessagePipelineManager.getContextLogger(), tlMessagePipelineManager.getModuleContext());
        this.sqsClient = SQS_MAP.computeIfAbsent(awsClientConfiguration, this::createSqsClient);
        handleUpdateModuleContext(tlMessagePipelineManager.getModuleContext());
    }

    /**
     * Recreate the metric registry if the module context was updated.
     *
     * @param moduleContext Update module context
     */
    public void handleUpdateModuleContext(ModuleContext moduleContext) {
        this.metricRegistry = new MetricRegistry(moduleContext);
        metricRegistry.counter(SQS_MESSAGE_ERROR_COUNTER).increment(0);
        for (int i = 1; i <= retrieveSqsRetries(); i++) {
            metricRegistry.counter(SQS_MESSAGE_SUCCESS_COUNTER, List.of(Pair.of(SQS_MESSAGE_RETRY_COUNT_TAG,
                    String.valueOf(i)))).increment(0);
        }
    }

    /**
     * Create SQS Client
     *
     * @param awsClientConfiguration AWS related configuration
     * @return SQS Client
     */
    private synchronized SqsAsyncClient createSqsClient(AwsClientConfiguration awsClientConfiguration) {
        getLogger().info("Creating SQS Client");
        return SqsAsyncClient.builder()
                .credentialsProvider(awsClientConfiguration.getCredentialsProvider())
                .overrideConfiguration(awsClientConfiguration.getClientOverrides())
                .region(awsClientConfiguration.getRegion())
                .build();
    }

    /**
     * Publish the given record to SQS
     *
     * @param kafkaConsumerRecords Record to publish to/update in SQS
     * @param pipelineManager Message pipeline manager
     * @param forDlq               true if messages are for the sqs dlq, otherwise false
     * @return Completable
     */
    public Completable sendMessageBatchToSqs(List<KafkaConsumerRecord<String, String>> kafkaConsumerRecords,
                                             TLMessagePipelineManager pipelineManager, boolean forDlq) {
        String queueUrl = forDlq ? sqsDlqUrl : sqsQueueUrl;
        if (PropertiesUtils.isLocal() || CollectionUtils.isEmpty(kafkaConsumerRecords)) {
            return Completable.complete();
        }
        if (StringUtils.isBlank(queueUrl)) {
            return Completable.error(new IllegalStateException("MPF SQS queue must be defined for app "
                    + getAppName() + " to consume messages"));
        }
        return Observable.fromIterable(kafkaConsumerRecords)
                .map(MPFSqsMessage::new)
                .flatMapSingle(this::trimMessageForSqs)
                .map(Json::encode)
                .flatMapSingle(Try::toSingle)
                .map(messageBody -> SendMessageBatchRequestEntry.builder()
                        .delaySeconds(Math.min(DELAY_SECONDS_MAX, calculateInitialSqsDelaySeconds()))
                        .messageBody(messageBody)
                        .id(DnpUtils.uuid())
                        .build())
                .buffer(MAX_SQS_BATCH_REQUEST_SIZE)
                .filter(sendMessageBatchRequestEntries -> {
                    int totalMessageSizeInBatch = sendMessageBatchRequestEntries.stream()
                            .mapToInt(entry -> entry.messageBody().length()).sum();
                    boolean shouldSkip = totalMessageSizeInBatch > MAX_SQS_MESSAGE_BATCH_SIZE;
                    if (shouldSkip) {
                        getLogger().error(String.format("The app %s sent messages to SQS DLQ", getAppName()));
                        new MPFBatchMetricRegistry(MPFSqsClient.class, pipelineManager.getModuleContext())
                                .getCounter("message.process.sqs.totalMessageSizeInBatchTooLarge.counter")
                                .increment(1);
                        return false;
                    }
                    return true;
                })
                .flatMapSingle(sendMessageBatchRequestEntries -> {
                    SendMessageBatchRequest sendMessageBatchRequest = SendMessageBatchRequest.builder()
                            .queueUrl(queueUrl)
                            .entries(sendMessageBatchRequestEntries)
                            .build();
                    return RxUtils.fromFuture(sqsClient.sendMessageBatch(sendMessageBatchRequest));
                }).toList()
                .flatMapCompletable(responses -> {
                    List<BatchResultErrorEntry> failures = responses.stream()
                            .filter(resp -> resp.hasFailed() && !resp.failed().isEmpty())
                            .map(SendMessageBatchResponse::failed)
                            .flatMap(List::stream)
                            .collect(Collectors.toList());
                    int skippedCount = kafkaConsumerRecords.size() - responses.size();
                    if (failures.isEmpty() && skippedCount == 0) {
                        return Completable.fromAction(() -> getLogger().info("Successfully sent {} messages to SQS",
                                kafkaConsumerRecords.size()));
                    }
                    getLogger().error("Failed to send " + failures.size() + " and skipped " + skippedCount + " of "
                            + kafkaConsumerRecords.size() + " messages to SQS. Errors: " + failures);
                    return Completable.error(convertErrorEntriesToThrowable(failures));
                })
                .doOnError(err -> getLogger().error("Failed to publish messages to SQS", err));
    }

    /**
     * Determine whether an error sending message to SQS should be retried.
     *
     * @param error Error encountered while trying to send message to SQS.
     * @return True if error should be retried (by reprocessing the message), false if message should be skipped instead
     */
    public static boolean isSqsSendErrorRetryable(Throwable error) {
        if (!MPFConfigRetriever.getInstance().blockConsumptionOnSqsError()) {
            return false;
        }
        return !(error.getCause() instanceof SqsException)
                || ((SqsException) error.getCause()).statusCode() != REQUEST_TOO_LARGE_STATUS_CODE;
    }

    /**
     * Trim the message's license plate if needed before sending to SQS.
     *
     * @param sqsMessage Message to trim
     * @return Sing of trimmed message
     */
    private Single<MPFSqsMessage> trimMessageForSqs(MPFSqsMessage sqsMessage) {
        return Json.decodeValueRelaxed(sqsMessage.getValue(), Message.class).toSingle()
                .map(message ->
                        trimLicensePlateIfNeeded(message, tlMessagePipelineManager.getModuleContext(), getLogger()))
                .map(Json::encode)
                .flatMap(Try::toSingle)
                .map(sqsMessage::withValue);
    }

    /**
     * Convert a set of batch result error entries to a throwable.
     *
     * @param errorEntries Error entries to convert
     * @return SqsException if one entry or CompositeException of SqsExceptions if multiple error entries.
     */
    private Throwable convertErrorEntriesToThrowable(List<BatchResultErrorEntry> errorEntries) {
        if (errorEntries.size() == 1) {
            return convertErrorEntryToThrowable(errorEntries.get(0));
        }
        return new CompositeException(errorEntries.stream().map(this::convertErrorEntryToThrowable)
                .collect(Collectors.toList()));
    }

    /**
     * Convert a batch result error entry to an SQS exception.
     *
     * @param errorEntry Error entry to convert
     * @return SqsException
     */
    private Throwable convertErrorEntryToThrowable(BatchResultErrorEntry errorEntry) {
        return SqsException.builder()
                .awsErrorDetails(AwsErrorDetails.builder()
                        .errorCode(errorEntry.code())
                        .errorMessage(errorEntry.message())
                        .build())
                .build();
    }

    /**
     * Change visibility timeout of a batch of messages if it has a receiptHandle (message already exists in sqs).
     *
     * @param kafkaConsumerRecords records to update visibility timeout of.
     * @return Completable
     */
    public Completable changeMessageVisibilityBatch(List<KafkaConsumerRecord<String, String>> kafkaConsumerRecords) {
        if (PropertiesUtils.isLocal() || CollectionUtils.isEmpty(kafkaConsumerRecords)) {
            return Completable.complete();
        }
        return Observable.fromIterable(kafkaConsumerRecords)
                .distinct(record -> new String(record.getDelegate().record().headers()
                        .lastHeader(MESSAGE_ID_HEADER).value()))
                .map(record -> {
                    int initialDelay = Integer.parseInt(new String(record.getDelegate().record().headers()
                            .lastHeader(INITIAL_DELAY_HEADER).value()));
                    int receiveCount = Integer.parseInt(new String(record.getDelegate().record().headers()
                            .lastHeader(RECEIVE_COUNT_HEADER).value()));
                    if (receiveCount >= retrieveSqsRetries()) {
                        metricRegistry.counter(SQS_MESSAGE_ERROR_COUNTER).increment();
                    }

                    return ChangeMessageVisibilityBatchRequestEntry.builder()
                            .receiptHandle(new String(record.getDelegate().record().headers()
                                    .lastHeader(RECEIPT_HANDLE_HEADER).value()))
                            .visibilityTimeout(Math.min(VISIBILITY_TIMEOUT_SEC_MAX,
                                    calculateSqsDelaySeconds(receiveCount, initialDelay)))
                            .id(new String(record.getDelegate().record().headers()
                                    .lastHeader(MESSAGE_ID_HEADER).value()))
                            .build();
                }).buffer(MAX_SQS_BATCH_REQUEST_SIZE)
                .map(changeVisibilityEntries -> ChangeMessageVisibilityBatchRequest.builder()
                        .queueUrl(sqsQueueUrl)
                        .entries(changeVisibilityEntries)
                        .build())
                .flatMapSingle(changeVisibilityRequest ->
                        RxUtils.fromFuture(sqsClient.changeMessageVisibilityBatch(changeVisibilityRequest)))
                .toList()
                .doOnSuccess(this::logChangeMessageVisibilityBatchResponse)
                .doOnError(err -> getLogger().warn("Failed to update message visibility timeout in SQS", err))
                .ignoreElement()
                .onErrorComplete();
    }

    /**
     * Change visibility timeout of a batch of messages if it has a receiptHandle (message already exists in sqs).
     *
     * @param kafkaConsumerRecords    records to update visibility timeout of.
     * @param visibilityTimeoutInMins Visibility timeout in minutes to update for the given records.
     * @return Completable
     */
    public Completable changeMessageVisibilityBatch(List<KafkaConsumerRecord<String, String>> kafkaConsumerRecords,
                                                    int visibilityTimeoutInMins) {
        if (PropertiesUtils.isLocal() || CollectionUtils.isEmpty(kafkaConsumerRecords)) {
            return Completable.complete();
        }
        return Observable.fromIterable(kafkaConsumerRecords)
                .distinct(record -> new String(record.getDelegate().record().headers()
                        .lastHeader(MESSAGE_ID_HEADER).value()))
                .map(record -> ChangeMessageVisibilityBatchRequestEntry.builder()
                        .receiptHandle(new String(record.getDelegate().record().headers()
                                .lastHeader(RECEIPT_HANDLE_HEADER).value()))
                        .visibilityTimeout(Math.min(VISIBILITY_TIMEOUT_SEC_MAX,
                                visibilityTimeoutInMins * 60))
                        .id(new String(record.getDelegate().record().headers()
                                .lastHeader(MESSAGE_ID_HEADER).value()))
                        .build())
                .buffer(MAX_SQS_BATCH_REQUEST_SIZE)
                .map(changeVisibilityEntries -> ChangeMessageVisibilityBatchRequest.builder()
                        .queueUrl(sqsQueueUrl)
                        .entries(changeVisibilityEntries)
                        .build())
                .flatMapSingle(changeVisibilityRequest ->
                        RxUtils.fromFuture(sqsClient.changeMessageVisibilityBatch(changeVisibilityRequest)))
                .toList()
                .doOnSuccess(this::logChangeMessageVisibilityBatchResponse)
                .doOnError(err -> getLogger().warn("Failed to update message visibility timeout in SQS", err))
                .ignoreElement()
                .onErrorComplete();
    }

    /**
     * Common logging of the response for changing message visibility
     *
     * @param responses Responses to log
     */
    private void logChangeMessageVisibilityBatchResponse(List<ChangeMessageVisibilityBatchResponse> responses) {
        List<BatchResultErrorEntry> failures = responses.stream()
                .filter(resp -> resp.hasFailed() && !resp.failed().isEmpty())
                .map(ChangeMessageVisibilityBatchResponse::failed)
                .flatMap(List::stream)
                .collect(Collectors.toList());
        if (failures.isEmpty()) {
            getLogger().debug(() -> "Successfully updated visibility timeout for "
                    + responses.size() + " messages in SQS");
        } else {
            getLogger().warn("Failed to update visibility timeout for {} of {} messages in SQS. "
                    + "Errors: {}", failures.size(), responses.size(), failures);
        }
    }

    /**
     * Receive messages from the sqs queue.
     *
     * @param maxNumberMessages max messages to poll for.
     * @return Single of the receive response.
     */
    public Single<ReceiveMessageResponse> receiveMessagesInMpfSqsQueue(Integer maxNumberMessages) {
        if (StringUtils.isBlank(sqsQueueUrl)) {
            return Single.error(new IllegalStateException("MPF SQS queue must be defined for app "
                    + getAppName() + " to poll messages"));
        }
        getLogger().debug("Sending receiveMessage to SQS");
        ReceiveMessageRequest receiveMessageRequest = ReceiveMessageRequest.builder()
                .queueUrl(sqsQueueUrl)
                .maxNumberOfMessages(maxNumberMessages)
                .attributeNamesWithStrings(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT.toString())
                .build();
        return RxUtils.fromFuture(sqsClient.receiveMessage(receiveMessageRequest))
                .doOnError(err -> getLogger().error("Failed to receive messages from SQS", err));
    }

    /**
     * Receive messages from the sqs queue and decode them to kafka records
     *
     * @param maxNumberMessages max messages to poll for
     * @param initialDelayInSec initial delay to note in the kafka record headers
     * @return Single list of kafka records.
     */
    public Single<List<KafkaConsumerRecord<String, String>>> receiveAndDecodeMessagesFromSqs(
            Integer maxNumberMessages, Integer initialDelayInSec) {
        return this.receiveMessagesInMpfSqsQueue(maxNumberMessages).map(response -> {
            getLogger().trace("Received response from SQS receiveMessage with {} messages",
                    response.messages().size());
            List<Pair<MPFSqsMessage, software.amazon.awssdk.services.sqs.model.Message>> messages =
                    response.messages().stream()
                            .map(message -> Pair.of(Json.decodeValue(message.body(), MPFSqsMessage.class)
                                            .orElseThrow(err ->
                                                    new IllegalStateException("Failed to decode MPFSqsMessage", err)),
                                    message))
                            .collect(Collectors.toList());
            List<KafkaConsumerRecord<String, String>> records = new ArrayList<>();
            for (Pair<MPFSqsMessage, software.amazon.awssdk.services.sqs.model.Message> message : messages) {
                ConsumerRecord<String, String> consumerRecord = new ConsumerRecord<>(
                        message.getLeft().getTopic(), message.getLeft().getPartition(),
                        message.getLeft().getOffset(), message.getLeft().getKey(),
                        message.getLeft().getValue());
                message.getLeft().getHeaders().forEach((key, value) ->
                        consumerRecord.headers().add(key, value.getBytes()));
                consumerRecord.headers().add(RECEIPT_HANDLE_HEADER,
                        message.getRight().receiptHandle().getBytes(StandardCharsets.UTF_8));
                consumerRecord.headers().add(QUEUE_URL_HEADER,
                        this.getSqsQueueUrl().getBytes(StandardCharsets.UTF_8));
                consumerRecord.headers().add(INITIAL_DELAY_HEADER,
                        initialDelayInSec.toString().getBytes(StandardCharsets.UTF_8));
                consumerRecord.headers().add(RECEIVE_COUNT_HEADER,
                        message.getRight().attributes()
                                .get(MessageSystemAttributeName.APPROXIMATE_RECEIVE_COUNT)
                                .getBytes(StandardCharsets.UTF_8));
                consumerRecord.headers().add(MESSAGE_ID_HEADER, message.getRight().messageId()
                        .getBytes(StandardCharsets.UTF_8));
                KafkaConsumerRecord<String, String> record = new KafkaConsumerRecord<>(
                        new KafkaConsumerRecordImpl<>(consumerRecord));
                records.add(record);
            }
            return records;
        });
    }

    /**
     * Creates or updates the MPF SQS queue and DLQ for the app if needed.
     *
     * @param messagePipelineConfigs Message pipeline configurations for the app to determine SQS queue configuration.
     * @return Completable
     */
    public Completable defineSqsQueues(List<ActionFetchAppMessageInfoMessagePipelineTypeDef> messagePipelineConfigs) {
        if (PropertiesUtils.isLocal()) {
            return Completable.complete();
        }
        String sqsQueueName = getSqsQueueName();
        String sqsDlqName = sqsQueueName + SQS_DLQ_NAME_SUFFIX;
        if (CollectionUtils.isEmpty(messagePipelineConfigs)) {
            getLogger().warn("No message pipeline is defined for {}, so no SQS queues will be defined at this time",
                    getAppName());
            return Completable.complete();
        }
        // Only one message pipeline per app supported at this time.
        ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig = messagePipelineConfigs.get(0);
        return getQueueUrls()
                .flatMapCompletable(queueUrls -> defineSqsDlq(queueUrls, sqsDlqName)
                        .flatMapCompletable(dlqUrl ->
                                defineSqsQueue(messagePipelineConfig, queueUrls, sqsQueueName, dlqUrl)));
    }

    /**
     * Getter for sqs queue url
     *
     * @return string of queue url
     */
    public String getSqsQueueUrl() {
        return sqsQueueUrl;
    }

    /**
     * Delete a batch of messages from SQS.
     *
     * @param recordsToDelete List of KafkaConsumerRecords to delete.
     * @return Completable
     */
    public Completable deleteSqsMessages(List<KafkaConsumerRecord<String, String>> recordsToDelete) {
        if (recordsToDelete.isEmpty()) {
            if (!Optional.ofNullable(getMessagePipelineConfig().getIsBatchProcessingEnabled()).orElse(false)) {
                getLogger().warn("No messages to delete from SQS");
            }
            return Completable.complete();
        }
        List<DeleteMessageBatchRequestEntry> entries = recordsToDelete.stream()
                .map(record -> {
                    if (Arrays.stream(record.getDelegate().record().headers().toArray())
                            .noneMatch(header -> SQS_THROTTLING_ERROR_ENCOUNTERED_HEADER.equals(header.key()))) {
                        metricRegistry.counter(SQS_MESSAGE_SUCCESS_COUNTER, List.of(Pair.of(SQS_MESSAGE_RETRY_COUNT_TAG,
                                        new String(record.getDelegate().record().headers()
                                                .lastHeader(RECEIVE_COUNT_HEADER).value()))))
                                .increment();
                    } else {
                        metricRegistry.counter(SQS_MESSAGE_ERROR_COUNTER).increment();
                    }
                    DeleteMessageBatchRequestEntry.Builder builder = DeleteMessageBatchRequestEntry.builder();
                    record.getDelegate().record().headers()
                            .forEach(header -> {
                                switch (header.key()) {
                                    case RECEIPT_HANDLE_HEADER:
                                        builder.receiptHandle(new String(header.value(), StandardCharsets.UTF_8));
                                        break;
                                    case MESSAGE_ID_HEADER:
                                        String messageId = new String(header.value(), StandardCharsets.UTF_8);
                                        getLogger().debug("Preparing to delete SQS message with messageId "
                                                + messageId);
                                        builder.id(messageId);
                                        break;
                                    default:
                                        break;
                                }
                            });
                    return builder.build();
                }).collect(Collectors.toList());
        return Observable.fromIterable(entries)
                .buffer(MAX_SQS_BATCH_REQUEST_SIZE)
                .map(batchRequestEntries -> DeleteMessageBatchRequest.builder().entries(batchRequestEntries)
                        .queueUrl(getSqsQueueUrl()).build())
                .flatMapSingle(batchRequest ->
                        RxUtils.fromFuture(sqsClient.deleteMessageBatch(batchRequest)))
                .toList()
                .doOnSuccess(responses -> {
                    List<BatchResultErrorEntry> failures = responses.stream()
                            .filter(resp -> resp.hasFailed() && !resp.failed().isEmpty())
                            .map(DeleteMessageBatchResponse::failed)
                            .flatMap(List::stream)
                            .collect(Collectors.toList());
                    if (failures.isEmpty()) {
                        getLogger().debug(() -> "Successfully deleted "
                                + recordsToDelete.size() + " messages from SQS");
                    } else {
                        getLogger().warn("Failed to delete {} of {} messages from SQS. Errors: {}",
                                failures.size(), recordsToDelete.size(), failures);
                    }
                })
                .ignoreElement()
                .doOnError(err -> getLogger().error("Error deleting messages from SQS", err))
                .onErrorComplete();
    }

    /*
     * Get urls of SQS queues
     *
     * @return Single list of urls of SQS queues
     */
    private Single<List<String>> getQueueUrls() {
        AtomicReference<String> nextToken = new AtomicReference<>(null);
        return Single.fromCallable(() -> ListQueuesRequest.builder()
                        .nextToken(nextToken.get())
                        .maxResults(LIST_QUEUES_MAX_RESULTS)
                        .queueNamePrefix(getSqsQueueNamePrefix())
                        .build())
                .flatMap(listQueuesRequest -> RxUtils.fromFuture(sqsClient.listQueues(listQueuesRequest)))
                .map(response -> {
                    nextToken.set(response.nextToken());
                    return response.queueUrls();
                }).repeatUntil(() -> StringUtils.isEmpty(nextToken.get()))
                .doOnError(err -> getLogger().error("Failed to retrieve SQS queue URLs", err))
                .collectInto(new ArrayList<>(), List::addAll);
    }

    /**
     * Define the MPF SQS DLQ if it does not already exist.
     *
     * @param queueUrls  URLs of existing SQS queues
     * @param sqsDlqName Name of DLQ to define
     * @return Single of the defined DLQ's URL.
     */
    private Single<String> defineSqsDlq(List<String> queueUrls, String sqsDlqName) {
        // If dlq exists, don't need to do anything
        // If dlq doesn't exist, create it
        // return dlq url
        Optional<String> dlqUrl = queueUrls
                .stream()
                .filter(url -> isSqsQueueUrlForName(url, sqsDlqName))
                .findFirst();
        if (dlqUrl.isPresent()) {
            return Single.just(dlqUrl.get())
                    .doOnSuccess(sqsDlqUrl -> getLogger().debug(() -> "MPF SQS DLQ exists for app "
                            + getAppName()));
        } else {
            CreateQueueRequest createQueueRequest = CreateQueueRequest.builder()
                    .queueName(sqsDlqName)
                    .attributes(Map.of(QueueAttributeName.MESSAGE_RETENTION_PERIOD, MESSAGE_RETENTION_PERIOD_SEC))
                    .tags(getQueueTags())
                    .build();

            return RxUtils.fromFuture(sqsClient.createQueue(createQueueRequest))
                    .map(CreateQueueResponse::queueUrl)
                    .doOnSuccess(sqsDlqUrl -> getLogger().info("Created MPF SQS DLQ for app {} with url {}",
                            getAppName(), sqsDlqUrl))
                    .doOnError(err -> getLogger().error(String.format(
                            "Failed to create MPF SQS DLQ for app %s with name %s", getAppName(), sqsDlqName), err));
        }
    }

    /**
     * Define the MPF SQS queue if it does not exist. If it does exist with different values, update it.
     *
     * @param messagePipelineConfig Message pipeline config used to determine SQS queue config.
     * @param queueUrls             URLs of existing SQS queues.
     * @param sqsQueueName          Name of SQS queue to define.
     * @param sqsDlqUrl             URL of DLQ for redrive policy.
     * @return Completable
     */
    private Completable defineSqsQueue(ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig,
                                       List<String> queueUrls, String sqsQueueName, String sqsDlqUrl) {
        this.sqsDlqUrl = sqsDlqUrl;
        Optional<String> queueUrl = queueUrls
                .stream()
                .filter(url -> isSqsQueueUrlForName(url, sqsQueueName))
                .findFirst();
        if (queueUrl.isPresent()) {
            sqsQueueUrl = queueUrl.get();
            GetQueueAttributesRequest getQueueAttributesRequest = GetQueueAttributesRequest.builder()
                    .attributeNames(QueueAttributeName.VISIBILITY_TIMEOUT,
                            QueueAttributeName.REDRIVE_POLICY,
                            QueueAttributeName.RECEIVE_MESSAGE_WAIT_TIME_SECONDS)
                    .queueUrl(sqsQueueUrl)
                    .build();
            return RxUtils.fromFuture(sqsClient.getQueueAttributes(getQueueAttributesRequest))
                    .flatMapCompletable(getQueueAttributesResponse ->
                            updateSqsQueue(messagePipelineConfig, getQueueAttributesResponse, sqsQueueUrl, sqsDlqUrl));

        } else {
            return createSqsQueue(messagePipelineConfig, sqsQueueName, sqsDlqUrl);
        }
    }

    /**
     * Update the SQS queue if needed based on the current message pipeline config.
     *
     * @param messagePipelineConfig      Message pipeline config to determine SQS queue config.
     * @param getQueueAttributesResponse Response describing existing attributes for SQS queue.
     * @param queueUrl                   URL of queue to update
     * @param dlqUrl                     URL of DLQ to use for updated queue's redrive policy
     * @return Completable once queue is updated.
     */
    private Completable updateSqsQueue(ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig,
                                       GetQueueAttributesResponse getQueueAttributesResponse,
                                       String queueUrl, String dlqUrl) {
        return getAttributesToUpdate(messagePipelineConfig, getQueueAttributesResponse, dlqUrl)
                .map(updatedAttributes -> SetQueueAttributesRequest.builder()
                .queueUrl(queueUrl)
                .attributes(updatedAttributes)
                .build())
                .flatMapCompletable(setQueueAttributesRequest -> {
                    if (setQueueAttributesRequest.hasAttributes()
                            && !setQueueAttributesRequest.attributes().isEmpty()) {
                        return RxUtils.fromFuture(sqsClient.setQueueAttributes(setQueueAttributesRequest))
                                .doOnSuccess(ign -> getLogger().info("Successfully updated attributes {} for MPF SQS"
                                                + " queue for app {}", setQueueAttributesRequest.attributes().keySet(),
                                        getAppName()))
                                .doOnError(err -> getLogger().error("Failed to update MPF SQS queue for app "
                                        + getAppName(), err))
                                .ignoreElement();
                    } else {
                        return Completable.fromAction(() -> getLogger().debug(() -> "No update needed for MPF SQS queue"
                                + " for app " + getAppName()));
                    }
                });
    }

    /**
     * Get the map of attributes that need to be updated for the SQS queue.
     *
     * @param messagePipelineConfig      Current message pipeline config to determine new SQS config
     * @param getQueueAttributesResponse Response of existing queue attributes
     * @param dlqUrl                     URL of DLQ to use for redrive policy
     * @return Single of map from attribute name to update to their new value. Map is empty if no update is required.
     */
    private Single<Map<QueueAttributeName, String>> getAttributesToUpdate(
            ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig,
            GetQueueAttributesResponse getQueueAttributesResponse, String dlqUrl) {
        return Single.fromCallable(() -> {
            Map<QueueAttributeName, String> updatedAttributes = new HashMap<>();
            String newVisibilityTimeout = calculateVisibilityTimeout(messagePipelineConfig);
            String newReceiveMessageWaitTimeSeconds = calculateReceiveMessageWaitTimeSeconds(messagePipelineConfig);
            if (!getQueueAttributesResponse.hasAttributes() || !Objects.equals(getQueueAttributesResponse.attributes()
                    .get(QueueAttributeName.VISIBILITY_TIMEOUT), newVisibilityTimeout)) {
                updatedAttributes.put(QueueAttributeName.VISIBILITY_TIMEOUT, newVisibilityTimeout);
            }
            if (!getQueueAttributesResponse.hasAttributes() || !Objects.equals(getQueueAttributesResponse.attributes()
                    .get(QueueAttributeName.RECEIVE_MESSAGE_WAIT_TIME_SECONDS), newReceiveMessageWaitTimeSeconds)) {
                updatedAttributes.put(QueueAttributeName.RECEIVE_MESSAGE_WAIT_TIME_SECONDS,
                        newReceiveMessageWaitTimeSeconds);
            }
            return updatedAttributes;
        }).flatMap(updatedAttributes -> {
            if (!getQueueAttributesResponse.hasAttributes()
                    || !getQueueAttributesResponse.attributes().containsKey(QueueAttributeName.REDRIVE_POLICY)) {
                return constructRedrivePolicy(messagePipelineConfig, dlqUrl)
                        .map(redrivePolicy -> {
                            updatedAttributes.put(QueueAttributeName.REDRIVE_POLICY, redrivePolicy);
                            return updatedAttributes;
                        });
            }
            return JsonObject.fromJson(getQueueAttributesResponse.attributes().get(QueueAttributeName.REDRIVE_POLICY))
                    .toSingle()
                    .flatMap(currentRedrivePolicy -> {
                        if (Objects.equals(currentRedrivePolicy.getInteger(MAX_RECEIVE_COUNT_KEY),
                                getMaxReceiveCount(messagePipelineConfig))) {
                            return Single.just(updatedAttributes);
                        } else {
                            return constructRedrivePolicy(messagePipelineConfig, dlqUrl)
                                    .map(redrivePolicy -> {
                                        updatedAttributes.put(QueueAttributeName.REDRIVE_POLICY, redrivePolicy);
                                        return updatedAttributes;
                                    });
                        }
                    });
        });
    }

    /**
     * Create a standard SQS queue with the given name based on the given dlq and pipeline config.
     *
     * @param messagePipelineConfig Pipeline config to determine SQS config
     * @param sqsQueueName          Name of queue to create
     * @param sqsDlqUrl             DLQ URL for redrive
     * @return Completable
     */
    private Completable createSqsQueue(ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig,
                                       String sqsQueueName, String sqsDlqUrl) {
        return constructRedrivePolicy(messagePipelineConfig, sqsDlqUrl)
                .map(redrivePolicy -> {
                    Map<QueueAttributeName, String> queueAttributes = new HashMap<>();
                    queueAttributes.put(QueueAttributeName.MESSAGE_RETENTION_PERIOD, MESSAGE_RETENTION_PERIOD_SEC);
                    queueAttributes.put(QueueAttributeName.VISIBILITY_TIMEOUT,
                            calculateVisibilityTimeout(messagePipelineConfig));
                    queueAttributes.put(QueueAttributeName.REDRIVE_POLICY, redrivePolicy);
                    queueAttributes.put(QueueAttributeName.RECEIVE_MESSAGE_WAIT_TIME_SECONDS,
                            calculateReceiveMessageWaitTimeSeconds(messagePipelineConfig));

                    return CreateQueueRequest.builder()
                            .queueName(sqsQueueName)
                            .attributes(queueAttributes)
                            .tags(getQueueTags())
                            .build();
                })
                .flatMapCompletable(createQueueRequest -> RxUtils.fromFuture(sqsClient.createQueue(createQueueRequest))
                        .doOnSuccess(response -> getLogger().info("Successfully created MPF SQS queue for"
                                + " app {} with url {}", getAppName(), response.queueUrl()))
                        .doOnError(err -> getLogger().error("Failed to create MPF SQS queue for app "
                                + getAppName(), err))
                        .map(createQueueResponse -> {
                            sqsQueueUrl = createQueueResponse.queueUrl();
                            return createQueueResponse;
                        })
                        .ignoreElement());
    }

    /**
     * Get the name of the MPF SQS queue.
     *
     * @return Name of the MPF SQS queue
     */
    private String getSqsQueueName() {
        return String.format("%s%s-mpf", getSqsQueueNamePrefix(),
                tlMessagePipelineManager.getModuleContext().getApplicationId());
    }

    /**
     * Get the prefix of the name of the MPF SQS queue.
     *
     * @return Cluster and environment prefix of MPF SQS queue name
     */
    private static String getSqsQueueNamePrefix() {
        return String.format("%s-%s-", EnvironmentUtils.getCluster(), EnvironmentUtils.getNamespace());
    }

    /**
     * Determine if the given Kafka record was received from SQS (true) or Kafka (false)
     *
     * @param record Kafka record
     * @return True if given Kafka record was received from SQS. False if received from Kafka.
     */
    public static boolean isMessageFromSqs(KafkaConsumerRecord<String, String> record) {
        return doesConsumerRecordContainHeader(record, RECEIPT_HANDLE_HEADER);
    }

    /**
     * Determine if the given SQS queue url has the given name
     *
     * @param url  SQS queue url
     * @param name SQS queue name
     * @return True if the SQS queue url has the given name. False if it does not have the given name.
     */
    private boolean isSqsQueueUrlForName(String url, String name) {
        return url.endsWith(SQS_URL_DELIMITER + name);
    }

    /**
     * Get the message pipeline config to use for SQS configuration from the pipeline manager.
     *
     * @return Message pipeline config to use for configuring SQS queues and messages
     */
    private ActionFetchAppMessageInfoMessagePipelineTypeDef getMessagePipelineConfig() {
        List<ActionFetchAppMessageInfoMessagePipelineTypeDef> messagePipelineConfigs = tlMessagePipelineManager
                .getMessagePipelines()
                .stream()
                .map(TLMessagePipeline::getConfig)
                .collect(Collectors.toList());
        if (CollectionUtils.isEmpty(messagePipelineConfigs)) {
            getLogger().warn("No message pipeline is defined for {}, so default SQS configs will be used",
                    getAppName());
            return new ActionFetchAppMessageInfoMessagePipelineTypeDef()
                    .withMpfSqsConfiguration(new MpfSqsConfigurationTypeDefinition()
                            .withMpfSqsRetries(MPF_SQS_RETRIES_DEFAULT)
                            .withMpfSqsInitialDelayInSeconds(MPF_SQS_INITIAL_DELAY_SECONDS_DEFAULT)
                            .withMpfSqsPollIntervalInMs(MPF_SQS_POLL_INTERVAL_MS_DEFAULT)
                            .withMpfSqsResumeAfterEmptyPolls(MPF_SQS_RESUME_AFTER_EMPTY_POLLS_DEFAULT));
        } else {
            // Only one message pipeline per app supported at this time.
            return messagePipelineConfigs.get(0);
        }
    }

    /**
     * Retrieve the SQS retries from message pipeline config.
     *
     * @return sqs retries
     */
    private int retrieveSqsRetries() {
        return getSqsConfig(getMessagePipelineConfig())
                .map(MpfSqsConfigurationTypeDefinition::getMpfSqsRetries)
                .orElse(MPF_SQS_RETRIES_DEFAULT);
    }

    /**
     * Calculate the initial sqsDelaySeconds for a message based on the pipeline config.
     *
     * @return sqs delay seconds
     */
    private int calculateInitialSqsDelaySeconds() {
        return getSqsConfig(getMessagePipelineConfig())
                .map(MpfSqsConfigurationTypeDefinition::getMpfSqsInitialDelayInSeconds)
                .orElse(MPF_SQS_INITIAL_DELAY_SECONDS_DEFAULT);
    }

    /**
     * Calculate the sqsDelaySeconds for a message based on the pipeline config and receive count.
     *
     * @param approximateReceiveCount Number of times the message has been received
     * @return sqs delay seconds
     */
    private int calculateSqsDelaySeconds(int approximateReceiveCount, int initialDelaySeconds) {
        return initialDelaySeconds * (int) (Math.min(Integer.MAX_VALUE,
                Math.round(Math.pow(MPF_SQS_DELAY_MULTIPLIER, approximateReceiveCount))));
    }

    /**
     * Calculate the visibility timeout for an SQS queue based on the given message pipeline config.
     *
     * @param messagePipelineConfig Message pipeline config
     * @return String of visibility timeout in seconds.
     */
    private String calculateVisibilityTimeout(ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig) {
        int processingTimeoutMin;
        if (BooleanUtils.isTrue(messagePipelineConfig.getIsParallelConsumerEnabled())
                && Objects.nonNull(messagePipelineConfig.getParallelConsumer())) {
            // Allow extra time for PC as may need to wait in partition queue before processing
            processingTimeoutMin = messagePipelineConfig.getParallelConsumer().getMaxMessageProcessingTimeInMins() * 2;
        } else {
            processingTimeoutMin = messagePipelineConfig.getMaxMessageProcessingTimeInMins();
        }

        return String.valueOf(Math.min(VISIBILITY_TIMEOUT_SEC_MAX,
                TimeUnit.MINUTES.toSeconds(processingTimeoutMin)));
    }

    /**
     * Calculate the receiveMessageWaitTimeSeconds for an SQS queue based on the given message pipeline config.
     *
     * @param messagePipelineConfig message pipeline config
     * @return String of receive message wait time in seconds
     */
    private String calculateReceiveMessageWaitTimeSeconds(
            ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig) {
        int consumerPollIntervalMs;
        if (BooleanUtils.isTrue(messagePipelineConfig.getIsParallelConsumerEnabled())
                && Objects.nonNull(messagePipelineConfig.getParallelConsumer())) {
            consumerPollIntervalMs = messagePipelineConfig.getParallelConsumer().getConsumerPollIntervalMs();
        } else {
            consumerPollIntervalMs = messagePipelineConfig.getConsumerPollIntervalMs();
        }

        return String.valueOf(Math.min(RECEIVE_MESSAGE_WAIT_TIME_SECONDS_MAX,
                TimeUnit.MILLISECONDS.toSeconds(consumerPollIntervalMs)));
    }

    /**
     * Get the max receive count from the mpfSqsRetries on the message pipeline config if available.
     * If not available, return the default.
     *
     * @param messagePipelineConfig message pipeline config
     * @return Maximum receive count based on mpfSqsRetries.
     */
    private Integer getMaxReceiveCount(ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig) {
        return getSqsConfig(messagePipelineConfig)
                .map(MpfSqsConfigurationTypeDefinition::getMpfSqsRetries)
                .orElse(MPF_SQS_RETRIES_DEFAULT);
    }

    /**
     * Get the appropriate SQS configuration depending on whether parallel consumer is enabled.
     *
     * @param messagePipelineConfig Message pipeline config
     * @return Optional of the SQS configuration to use from the pipeline config.
     */
    private static Optional<MpfSqsConfigurationTypeDefinition> getSqsConfig(
            ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig) {
        if (BooleanUtils.isTrue(messagePipelineConfig.getIsParallelConsumerEnabled())
                && Objects.nonNull(messagePipelineConfig.getParallelConsumer())) {
            return Optional.ofNullable(messagePipelineConfig.getParallelConsumer().getMpfSqsConfiguration());
        }
        return Optional.ofNullable(messagePipelineConfig.getMpfSqsConfiguration());
    }

    /**
     * Encode a redrive policy for an SQS queue based on the given message pipeline config and dlq url
     *
     * @param messagePipelineConfig message pipeline config
     * @param dlqUrl                URL of DLQ for redrive
     * @return Single of JSON-encoded redrive policy.
     */
    private Single<String> constructRedrivePolicy(ActionFetchAppMessageInfoMessagePipelineTypeDef messagePipelineConfig,
                                                  String dlqUrl) {
        GetQueueAttributesRequest getQueueAttributesRequest = GetQueueAttributesRequest.builder()
                .queueUrl(dlqUrl)
                .attributeNames(QueueAttributeName.QUEUE_ARN)
                .build();
        return RxUtils.fromFuture(sqsClient.getQueueAttributes(getQueueAttributesRequest))
                .map(getQueueAttributesResponse -> {
                    if (getQueueAttributesResponse.hasAttributes()
                            && getQueueAttributesResponse.attributes().containsKey(QueueAttributeName.QUEUE_ARN)) {
                        return getQueueAttributesResponse.attributes().get(QueueAttributeName.QUEUE_ARN);
                    } else {
                        throw new IllegalStateException("Unable to retrieve SQS queue ARN for " + dlqUrl);
                    }
                })
                .flatMap(dlqArn -> {
                    JsonObject redrivePolicy = new JsonObject();
                    redrivePolicy.put(DEAD_LETTER_TARGET_ARN_KEY, dlqArn);
                    redrivePolicy.put(MAX_RECEIVE_COUNT_KEY, getMaxReceiveCount(messagePipelineConfig));
                    return redrivePolicy.encode().toSingle();
                });
    }

    /**
     * Return the tags to use with MPF SQS queues
     *
     * @return tags to set on MPF SQS queues
     */
    private Map<String, String> getQueueTags() {
        Map<String, String> tags = new HashMap<>();
        tags.put(TAG_ENVIRONMENT, getEnvironmentTagValue());
        tags.put(TAG_CLUSTER, EnvironmentUtils.getCluster());
        tags.put(TAG_APPNAME, getAppName());
        return tags;
    }

    /**
     * Get the value of the SQS tag of the environment for the queue.
     *
     * @return SQS queue environment tag value.
     */
    private String getEnvironmentTagValue() {
        return String.format("%s-%s", EnvironmentUtils.getCluster(), EnvironmentUtils.getNamespace());
    }

    /**
     * Get current context logger from the pipeline manager.
     *
     * @return Context logger
     */
    private ContextLogger getLogger() {
        return tlMessagePipelineManager.getContextLogger();
    }

    /**
     * Get current app name from the pipeline manager's module context.
     *
     * @return App name
     */
    private String getAppName() {
        return tlMessagePipelineManager.getModuleContext().getApplicationName();
    }
}
