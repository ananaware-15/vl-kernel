/*
 *  Copyright (C) 2022. TraceLink Inc.
 *  All rights reserved.
 *  www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.utils;

import io.micrometer.core.instrument.Timer;
import io.reactivex.Completable;
import io.reactivex.Single;

/**
 * Class to capture metric of a method that returns Completable, Single, or a Maybe
 */
public class MetricUtils {

    // Summaries
    public static final String KAFKA_THROTTLE_TIME_SUMMARY = "kafka.throttle.time";
    public static final String KAFKA_REQUEST_SIZE_BYTES_SUMMARY = "kafka.request.size.bytes";
    public static final String MESSAGE_FILE_SIZE_SUMMARY = "message.file.size.bytes";

    // Counters
    public static final String PARTITION_GROUP_INVALID_COUNTER = "partition.group.invalid.group";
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
    public static final String CONSUMER_RESTART_COUNTER = "consumer.restart";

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
    public static final String POLL_COMPLETION_TIMER = "poll.completion.time";

    // Tags
    public static final String MESSAGE_CONSUMER_GROUP_NAME_TAG = "message.consumer.group.name";
    public static final String MESSAGE_CONSUMER_POSITION_TAG = "message.consumer.position";
    public static final String MESSAGE_TOPIC_NAME_TAG = "message.topic.name";
    public static final String MESSAGE_PARTITION_GROUP_NAME_TAG = "message.partition.group.name";
    public static final String MESSAGE_PARTITION_NUMBER_TAG = "message.partition.number";
    public static final String MESSAGE_CALLING_APP_NAME_TAG = "message.calling.app.name";
    public static final String MESSAGE_CLASS_TAG = "message.class";
    public static final String MESSAGE_HANDLER_TYPE_TAG = "message.handler.type";
    public static final String MESSAGE_HANDLER_CODE_TYPE_JS_TAG = "js";
    public static final String MESSAGE_HANDLER_CODE_TYPE_RX_TAG = "rx";
    public static final String MESSAGE_HANDLER_CODE_TYPE_TAG = "message.handler.code.type";
    public static final String MESSAGE_CLASS_MISSING_TAG = "-";
    public static final String MESSAGE_SIZE_TAG = "message.size.bucket";

    public static Completable wrapMetricInCompletable(Completable handler, Timer timer) {
        return Single.fromCallable(Timer::start)
                .flatMapCompletable(sample -> handler.doOnEvent(th -> sample.stop(timer)));
    }

    public static <T> Single<T> wrapMetricInSingle(Single<T> handler, Timer timer) {
        return Single.fromCallable(Timer::start)
                .flatMap(sample -> handler.doOnEvent((res, ex) -> sample.stop(timer)));
    }
}
