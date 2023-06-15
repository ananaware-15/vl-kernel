/*
 * Copyright (C) 2022. TraceLink Inc.
 * All rights reserved.
 * www.tracelink.com
 */

package com.tracelink.dnp.sdk.mpf.kafka;

import com.tracelink.dnp.api.messages.v2.payload.PartitionGroupConfiguration;
import com.tracelink.dnp.pojos.applicationmanager.fetchmessagetopicsresponsev2.PartitionGroupRangeTypeDefinition;
import com.tracelink.dnp.sdk.config.MPFPartitionGroupInfoRetriever;
import com.tracelink.dnp.sdk.mpf.message.v2.Message;
import com.tracelink.dnp.utils.parser.Json;
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.producer.internals.DefaultPartitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.utils.Utils;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.DEFAULT_PARTITION_GROUP;

public class MPFCustomPartitioner extends DefaultPartitioner {

    @Override
    public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes, Cluster cluster) {
        System.out.println("Called custom partitioner");
        PartitionGroupConfiguration config = (PartitionGroupConfiguration) key;
        boolean configIsNull = Objects.isNull(config);
        if (configIsNull) System.out.println("PG Config is null");
        String group = configIsNull || StringUtils.isBlank(config.getPartitionGroupName())
                ? DEFAULT_PARTITION_GROUP
                : config.getPartitionGroupName();
        System.out.println("Group is: " + group);
        List<PartitionGroupRangeTypeDefinition> ranges = MPFPartitionGroupInfoRetriever.getInstance()
                .getPartitionGroupsFromCache(topic.replace(".", ":")).get(group).getRanges();
        List<Integer> partitions = new ArrayList<>();
        ranges.forEach(range -> {
            for (int i = range.getStartIndex(); i <= range.getEndIndex(); i++) {
                partitions.add(i);
                System.out.println("Adding partition: " + i);
            }
        });

        String partitionKey;
        if (configIsNull || StringUtils.isBlank(config.getPartitionKey())) {
            partitionKey = Json.decodeValue((String) value, Message.class)
                    .orElseThrow(err -> new RuntimeException("Error decoding Message in MPFCustomPartitioner", err))
                    .getMessageProcessingId();
        } else {
            partitionKey = config.getPartitionKey();
        }
        System.out.println("Partition key: " + partitionKey);

        int index = Utils
                .toPositive(Utils.murmur2(partitionKey.getBytes(StandardCharsets.UTF_8))) % (partitions.size());

        System.out.println("Index: " + index);
        System.out.println("Chosen partition: " + partitions.get(index));
        return partitions.get(index);
    }
}
