/*
 * Copyright (C) 2021. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.kernel.awskafkalistcluster;

import com.google.common.base.Strings;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.exceptions.NotFoundException;
import com.tracelink.dnp.utils.RxUtils;
import io.reactivex.Single;
import io.reactivex.schedulers.Schedulers;
import org.apache.commons.collections4.CollectionUtils;
import software.amazon.awssdk.auth.credentials.DefaultCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.retry.RetryPolicy;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.kafka.KafkaAsyncClient;
import software.amazon.awssdk.services.kafka.model.ClusterInfo;
import software.amazon.awssdk.services.kafka.model.GetBootstrapBrokersRequest;
import software.amazon.awssdk.services.kafka.model.GetBootstrapBrokersResponse;
import software.amazon.awssdk.services.kafka.model.ListClustersResponse;

import java.time.Duration;
import java.util.Optional;

/**
 * Class for providing aws msk bootstrap server addresses.
 */
public class AWSKafkaUtil {

    private final ContextLogger logger;
    private final KafkaAsyncClient awsKafkaClient;

    /**
     * Constructor.
     * @param logger logger
     */
    public AWSKafkaUtil(ContextLogger logger) {
        this.logger = logger;
        var overrides = ClientOverrideConfiguration.builder()
                .retryPolicy(buildRetryPolicy())
                .build();
        DefaultCredentialsProvider credentialsProvider = DefaultCredentialsProvider.builder().build();
        logger.info("aws access key : {}", credentialsProvider.resolveCredentials().accessKeyId());

        this.awsKafkaClient = KafkaAsyncClient.builder()
                .overrideConfiguration(overrides)
                .credentialsProvider(credentialsProvider)
                .region(Region.of(TLSystemUtils.getSystemEnvRegion()))
                .build();
    }

    private RetryPolicy buildRetryPolicy() {
        var tlRetryCondition = new TLKafkaRetryCondition(logger);
        int buildMaxError = 10;
        Duration buildBaseDelay = TLKafkaBackoffStrategy.TL_DEFAULT_BASE_DELAY;
        Duration buildThrottledBaseDelay = TLKafkaBackoffStrategy.TL_DEFAULT_THROTTLED_BASE_DELAY;
        Duration buildMaxBackoff = TLKafkaBackoffStrategy.TL_DEFAULT_MAX_BACKOFF_IN_MILLISECONDS;
        var buildBackoffStrategy = new TLKafkaBackoffStrategy(buildBaseDelay,
                buildThrottledBaseDelay, buildMaxBackoff, logger);

        return RetryPolicy.builder()
                .retryCondition(tlRetryCondition)
                .numRetries(buildMaxError)
                .backoffStrategy(buildBackoffStrategy)
                .build();
    }

    /**
     * Retrieves bootstrap server information from MSK cluster if kafka cluster name is provided,
     *
     * @return The bootstrap server addresses.
     */
    public Single<String> refreshBootstrapServerAddresses() {

        String clusterNameServerAddress = TLSystemUtils.getSystemEnvKafkaClusterName();
        logger.info("Refreshing bootstrap server addresses from cluster {}", clusterNameServerAddress);
        if (TLSystemUtils.LOCALHOST.equals(clusterNameServerAddress)) {
            return Single.just(TLSystemUtils.LOCALHOST);
        } else {
            return RxUtils.fromFuture(awsKafkaClient.listClusters())
                    .subscribeOn(Schedulers.io())
                    .doOnError(err -> logger.error("msk list cluster error.", err))
                    .flatMap(clusterResponse -> getBootStrapServerAddress(clusterNameServerAddress, clusterResponse));
        }
    }

    private Single<String> getBootStrapServerAddress(String clusterNameServerAddress,
                                                     ListClustersResponse clusterResponse) {
        if (CollectionUtils.isNotEmpty(clusterResponse.clusterInfoList())) {
            Optional<ClusterInfo> clusterInfo = clusterResponse.clusterInfoList().stream()
                    .filter(cluster -> clusterNameServerAddress.equals(cluster.clusterName()))
                    .findFirst();

            if (clusterInfo.isPresent()) {
                GetBootstrapBrokersResponse response = GetBootstrapBrokersResponse.builder().build();
                GetBootstrapBrokersRequest getBootstrapBrokersRequest =
                        GetBootstrapBrokersRequest.builder()
                                .clusterArn(clusterInfo.get().clusterArn())
                                .build();
                return RxUtils.fromFuture(awsKafkaClient
                        .getBootstrapBrokers(getBootstrapBrokersRequest))
                        .subscribeOn(Schedulers.io())
                        .onErrorResumeNext(ex -> {
                            logger.error("msk get bootstrap brokers error.", ex);
                            return Single.just(response);
                        })
                        .map(bootstrapBrokerResponse -> {
                            var bootstrapServerAddresses = Strings.isNullOrEmpty(bootstrapBrokerResponse
                                    .bootstrapBrokerStringTls()) ? clusterNameServerAddress :
                                    bootstrapBrokerResponse.bootstrapBrokerStringTls();
                            logger.info("Finished fetching bootstrapServerAddresses: {}",
                                    bootstrapServerAddresses);
                            return bootstrapServerAddresses;
                        });
            }
        }
        logger.error("Failed to get bootstrap addresses for cluster: {}", clusterNameServerAddress);
        return Single.error(new NotFoundException(
                String.format("List of clusters does not contain cluster name: %s",
                        clusterNameServerAddress)));
    }
}
