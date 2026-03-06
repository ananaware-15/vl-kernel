/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;

import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ConcurrentMap;
import java.util.stream.Collectors;

/**
 * Class to capture metric of a method that returns Completable, Single, or a Maybe
 */
public class MetricUtils {

    // Summaries
    public static final String KAFKA_THROTTLE_TIME_SUMMARY = "kafka.throttle.time";
    public static final String KAFKA_REQUEST_SIZE_BYTES_SUMMARY = "kafka.request.size.bytes";
    public static final String MESSAGE_FILE_SIZE_SUMMARY = "message.file.size.bytes";
    // PC
    public static final String PC_PARTITION_QUEUE_SIZE = "mpf.parallel.consumer.partition.queue.size";
    public static final String PC_WORKER_QUEUE_SIZE = "mpf.parallel.consumer.worker.queue.size";
    public static final String PC_SQS_WORKER_QUEUE_SIZE = "mpf.parallel.consumer.sqs.worker.queue.size";
    public static final String PC_KAFKA_COMMIT_SIZE = "mpf.parallel.consumer.kafka.commit.size";
    public static final String PC_REDIS_COMMIT_SIZE = "mpf.parallel.consumer.redis.commit.size";

    // Counters
    public static final String PARTITION_GROUP_INVALID_COUNTER = "partition.group.invalid.group";
    public static final String MESSAGE_TOO_LARGE_TO_BYPASS_S3_COUNTER = "message.exceed.bypass.s3.size";
    public static final String MESSAGE_PRODUCER_BYTES_COUNTER = "message.producer.bytes";
    public static final String MESSAGE_PRODUCER_PARTITION_COUNTER = "message.producer.partition";
    public static final String MESSAGE_CONSUMER_PARTITION_COUNTER = "message.consumer.partition";
    public static final String MESSAGE_SUCCESS_COUNTER = "message.success";
    public static final String MESSAGE_ERROR_COUNTER = "message.error";
    public static final String MESSAGE_SKIP_COUNTER = "message.skip";
    public static final String MESSAGE_S3_THROTTLING_ERROR_COUNTER = "message.s3.throttling.errors";
    public static final String EXECUTE_PRECOMMITHOOK_FAILURE_COUNTER = "execute.precommithook.failure.counter";
    public static final String MESSAGE_WAIT_CYCLE_COUNTER = "message.wait.cycle";
    public static final String MESSAGE_WAIT_CYCLE_EXCEEDED_COUNTER = "message.max.wait.cycle.exceeded";
    public static final String MESSAGE_OVER_MEMORY_LIMIT_COUNTER = "message.over.memory.limit";
    public static final String SQS_MESSAGE_SUCCESS_COUNTER = "sqs.message.success";
    public static final String SQS_MESSAGE_ERROR_COUNTER = "sqs.message.error";
    public static final String SQS_MESSAGE_RETRY_COUNT_TAG = "sqs.message.retry.count";
    public static final String SQS_SEND_MESSAGE_ERROR_SKIP_COUNTER = "sqs.send.message.error.skip";
    public static final String SQS_SEND_MESSAGE_ERROR_RETRY_COUNTER = "sqs.send.message.error";
    public static final String SQS_SEND_MESSAGE_RETRY_COUNT_TAG = "sqs.send.retry.count";
    public static final String CONSUMER_RESTART_COUNTER = "consumer.restart";
    public static final String CONSUMER_DEPLOYMENT_ERROR_SHUTDOWN_COUNTER = "consumer.deployment.error.shutdown";

    // Timers
    public static final String HANDLE_MESSAGE_SUCCESS_TIMER = "handleMessage.success";
    public static final String HANDLE_MESSAGE_ERROR_TIMER = "handleMessage.failed";
    public static final String PROCESS_MESSAGE_SUCCESS_TIMER = "processMessage.success";
    public static final String PROCESS_MESSAGE_ERROR_TIMER = "processMessage.failed";
    public static final String MESSAGE_HANDLER_EXECUTION_TIME_TIMER = "message.handler.execution.time";
    public static final String PRE_PROCESS_LATENCY_TIMER = "preprocess.latency";
    public static final String POST_PROCESS_LATENCY_TIMER = "postprocess.latency";
    public static final String EXECUTE_PRECOMMITHOOK_TIMER = "execute.precommithook";
    public static final String POST_MESSAGE_PROCESS_TIMER = "post.message.process";
    public static final String PRECOMMITHOOK_TIMER = "preCommitHook";
    public static final String MESSAGE_PROCESS_LATENCY_TIMER = "message.process.latency";
    public static final String KAFKA_OFFSET_REQUEST_LATENCY_TIMER = "kafka.offset.request.latency";
    public static final String KAFKA_REQUEST_LATENCY_TIMER = "kafka.request.latency";
    public static final String S3_READ_REQUEST_LATENCY_TIMER = "s3.read.request.latency";
    public static final String S3_WRITE_REQUEST_LATENCY_TIMER = "s3.write.request.latency";
    public static final String S3_GETOBJECTATTRIBUTES_TIMER = "s3.getObjectAttributes";
    public static final String S3_PAYLOAD_COPY_TIMER = "s3.payload.copy";
    public static final String S3_GENERATEPRESIGNEDURL_TIMER = "s3.generatePresignedUrl";
    public static final String MULTIREGION_S3_STATIC_COPY_TIMER = "multiregion.s3.static.copy";
    public static final String MULTIREGION_S3_TRANSFER_COPY_TIMER = "multiregion.s3.transfer.copy";
    public static final String MULTIREGION_GET_PRESIGNED_MESSAGE_TIMER = "multiregion.get.presigned.message";
    public static final String MESSAGE_IDLE_TIMER = "message.idle.time";
    public static final String COMMIT_TIMER = "commit.time";
    public static final String POLL_COMPLETION_TIMER = "poll.completion.time";
    // PC
    public static final String PC_PROCESSOR_IDLE_TIMER = "mpf.parallel.consumer.processor.idle.time";
    public static final String PC_PARTITION_PAUSE_TIMER = "mpf.parallel.consumer.partition.pause.length";

    // Tags
    public static final String MESSAGE_CONSUMER_GROUP_NAME_TAG = "message.consumer.group.name";
    public static final String CONSUMER_GROUP_NAME_TAG = "consumer.group.name";
    public static final String MESSAGE_CONSUMER_POSITION_TAG = "message.consumer.position";
    public static final String MESSAGE_TOPIC_NAME_TAG = "message.topic.name";
    public static final String MESSAGE_TYPE_NAME_TAG = "message.type.name";
    public static final String MESSAGE_PARTITION_GROUP_NAME_TAG = "message.partition.group.name";
    public static final String PARTITION_GROUP_NAME_TAG = "partition.group.name";
    public static final String MESSAGE_PARTITION_NUMBER_TAG = "message.partition.number";
    public static final String MESSAGE_CALLING_APP_NAME_TAG = "message.calling.app.name";
    public static final String MESSAGE_CLASS_TAG = "message.class";
    public static final String MESSAGE_HANDLER_TYPE_TAG = "message.handler.type";
    public static final String MESSAGE_HANDLER_CODE_TYPE_JS_TAG = "js";
    public static final String MESSAGE_HANDLER_CODE_TYPE_RX_TAG = "rx";
    public static final String MESSAGE_HANDLER_CODE_TYPE_TAG = "message.handler.code.type";
    public static final String MESSAGE_CLASS_MISSING_TAG = "-";
    public static final String MESSAGE_SIZE_TAG = "message.size.bucket";
    // PC
    public static final String PC_WORK_CLASSIFICATION_TAG = "work.classification";

    private static final long SIZE_1_KB = 1000L;
    private static final long KB_PER_MB = 1000L;
    private static final long KB_PER_GB = KB_PER_MB * KB_PER_MB;
    // Default bucket boundaries 10KB, 50KB, 100KB, 1MB, 10MB, 100MB, 1GB (Uses 1 MB = 1000 KB).
    private static final List<Long> DEFAULT_MESSAGE_SIZE_RANGES =
            List.of(10L, 50L, 100L, KB_PER_MB, 10 * KB_PER_MB, 100 * KB_PER_MB, KB_PER_GB);
    public static final String MESSAGE_SIZE_RANGE_CONFIG_KEY = "mpfMessageSizeMetricRanges";
    private static final ConcurrentMap<String, List<Long>> MESSAGE_SIZE_RANGE_MAP = Maps.newConcurrentMap();

    public static Completable wrapMetricInCompletable(Completable handler, Timer timer) {
        return Single.fromCallable(Timer::start)
                .flatMapCompletable(sample -> handler.doOnEvent(th -> sample.stop(timer)));
    }

    public static <T> Single<T> wrapMetricInSingle(Single<T> handler, Timer timer) {
        return Single.fromCallable(Timer::start)
                .flatMap(sample -> handler.doOnEvent((res, ex) -> sample.stop(timer)));
    }

    /**
     * Get a sorted list of message size ranges based on app config.
     *
     * @return Sorted list of message size range boundaries from comma-separated list in app config
     */
    private static List<Long> getMessageSizeRangesFromAppConfig(ModuleContext moduleContext, ContextLogger logger) {
        String messageSizeRangeConfigValue = (String) moduleContext.getConfigMap().get(MESSAGE_SIZE_RANGE_CONFIG_KEY);
        if (StringUtils.isBlank(messageSizeRangeConfigValue)) {
            return DEFAULT_MESSAGE_SIZE_RANGES;
        }
        return MESSAGE_SIZE_RANGE_MAP.computeIfAbsent(messageSizeRangeConfigValue,
                messageSizeRangeConfig -> parseAndSortMessageSizeRanges(messageSizeRangeConfig, logger));
    }

    /**
     * Parse and sort the message size ranges from the app config.
     *
     * @param messageSizeRangeConfigValue   App config value for message size ranges.
     * @param defaultLogger                 Context logger
     * @return Sorted list of message size range boundaries.
     */
    private static List<Long> parseAndSortMessageSizeRanges(String messageSizeRangeConfigValue,
                                                            ContextLogger defaultLogger) {
        List<Long> sanitizedList = Arrays.stream(messageSizeRangeConfigValue.split(","))
                .map(size -> {
                    long parsedValue;
                    try {
                        parsedValue = Long.parseLong(size);
                    } catch (NumberFormatException exception) {
                        defaultLogger.warn("Invalid message size found for app config {}."
                                + " Found {}, was expecting a number", MESSAGE_SIZE_RANGE_CONFIG_KEY, size);
                        parsedValue = 0;
                    }
                    return parsedValue;
                }).filter(size -> size > 0)
                .sorted()
                .collect(Collectors.toList());
        if (CollectionUtils.isEmpty(sanitizedList)) {
            return DEFAULT_MESSAGE_SIZE_RANGES;
        }
        return sanitizedList;
    }

    /**
     * Get the bucket for the given message size based on app config.
     *
     * @param messageSize   Total message size of the message.
     * @param moduleContext module context to retrieve the ranges from app config
     * @param logger        context logger
     * @return Message size bucket tag value
     */
    public static String getMessageSizeBucket(long messageSize, ModuleContext moduleContext, ContextLogger logger) {
        List<Long> sizeRanges = getMessageSizeRangesFromAppConfig(moduleContext, logger);
        long minSize = 0;
        for (long size : sizeRanges) {
            if (messageSize <= size * SIZE_1_KB) {
                return formatMessageSizeBucketTagValue(minSize, size);
            }
            minSize = size;
        }
        return String.format("> %s", formatMessageSize(minSize));
    }

    /**
     * Format the message size range boundaries for a metric tag value.
     *
     * @param minSizeInKb Low end of message size range (in KB)
     * @param maxSizeInKb High end of message size range (in KB)
     * @return Formatted tag value for the message size bucket with the given boundaries.
     */
    private static String formatMessageSizeBucketTagValue(long minSizeInKb, long maxSizeInKb) {
        return String.format("%s - %s", formatMessageSize(minSizeInKb), formatMessageSize(maxSizeInKb));
    }

    /**
     * Format the given message size to display as a tag.
     *
     * @param messageSizeInKb Size to format (in KB)
     * @return String-formatted size
     */
    public static String formatMessageSize(double messageSizeInKb) {
        if (messageSizeInKb < KB_PER_MB) {
            return messageSizeInKb + " KB";
        } else if (messageSizeInKb < KB_PER_GB) {
            return (messageSizeInKb / KB_PER_MB) + " MB";
        } else {
            return (messageSizeInKb / KB_PER_GB) + " GB";
        }
    }
}
