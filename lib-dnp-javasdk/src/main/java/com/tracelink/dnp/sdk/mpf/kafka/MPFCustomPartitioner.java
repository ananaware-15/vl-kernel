/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.PartitionGroup;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.PartitionGroupRangeTypeDefinition;
import com.tracelink.dnp.sdk.config.MPFPartitionGroupInfoRetriever;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.adminutils.mpf.message.Message;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.kafka.client.util.TLMPFKafkaUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.producer.internals.DefaultPartitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.utils.Utils;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_PARTITION_GROUP;

/**
 * Class to provide custom partitioning logic for MPF.
 * Created on 15JUN2023
 */
public class MPFCustomPartitioner extends DefaultPartitioner {

    private static final ContextLogger logger = DnpLoggerFactory.builder().createLogger(MPFCustomPartitioner.class);

    @Override
    public int partition(String topic, Object key, byte[] keyBytes, Object messageJson, byte[] valueBytes,
                         Cluster cluster) {
        PartitionGroupConfiguration config = Json.decodeValue((String) key, PartitionGroupConfiguration.class).get();
        String providedGroupName = StringUtils.isBlank(config.getPartitionGroupName())
                ? DEFAULT_PARTITION_GROUP
                : config.getPartitionGroupName();
        logger.debug(() -> "Partition Group: " + providedGroupName);
        Map<String, PartitionGroup> partitionGroups = MPFPartitionGroupInfoRetriever.getInstance()
                .getPartitionGroupsFromCache(TLMPFKafkaUtils.convertKafkaTopicToMPFTopicFQN(topic));
        String finalGroupName = partitionGroups.containsKey(providedGroupName)
                ? providedGroupName : DEFAULT_PARTITION_GROUP;
        PartitionGroup partitionGroup = partitionGroups.get(finalGroupName);
        List<PartitionGroupRangeTypeDefinition> ranges = partitionGroup.getRanges();
        List<Integer> partitions = new ArrayList<>();
        ranges.forEach(range -> {
            for (int i = range.getStartIndex(); i <= range.getEndIndex(); i++) {
                partitions.add(i);
            }
        });

        String partitionKey;
        if (StringUtils.isBlank(config.getPartitionKey())) {
            String mpId = Json.decodeValue((String) messageJson, Message.class)
                    .orElseThrow(err -> new RuntimeException("Error decoding Message in MPFCustomPartitioner", err))
                    .getMessageProcessingId();
            partitionKey = StringUtils.substring(mpId, mpId.length() - 36);
        } else {
            partitionKey = config.getPartitionKey();
        }
        logger.debug(() -> "Partition key: " + partitionKey);

        int index = Utils
                .toPositive(Utils.murmur2(partitionKey.getBytes(StandardCharsets.UTF_8))) % (partitions.size());
        int partition = partitions.get(index);

        MPFPartitionGroupInfoRetriever.getInstance()
                .incrementProducerPartitionCounter(topic, finalGroupName, partition);

        logger.debug(() -> "Chosen partition: " + partition);
        return partition;
    }

    @Override
    public void onNewBatch(String topic, Cluster cluster, int prevPartition) {
    }
}
