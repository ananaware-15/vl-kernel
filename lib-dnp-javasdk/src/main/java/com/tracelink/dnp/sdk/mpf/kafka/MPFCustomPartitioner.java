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
import org.apache.commons.lang3.StringUtils;
import org.apache.kafka.clients.producer.internals.DefaultPartitioner;
import org.apache.kafka.common.Cluster;
import org.apache.kafka.common.utils.Utils;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

public class MPFCustomPartitioner extends DefaultPartitioner {
    private static final String DEFAULT_PARTITION_GROUP = "DEFAULT_PARTITION_GROUP";

    @Override
    public int partition(String topic, Object key, byte[] keyBytes, Object value, byte[] valueBytes, Cluster cluster) {
        PartitionGroupConfiguration config = (PartitionGroupConfiguration) key;
        String group = StringUtils.isBlank(config.getPartitionGroupName())
                ? DEFAULT_PARTITION_GROUP
                : config.getPartitionGroupName();
        List<PartitionGroupRangeTypeDefinition> ranges = MPFPartitionGroupInfoRetriever.getInstance()
                .getPartitionGroupsFromCache(topic).get(group).getRanges();
        List<Integer> partitions = new ArrayList<>();
        ranges.forEach(range -> {
            for (int i = range.getStartIndex(); i <= range.getEndIndex(); i++) {
                partitions.add(i);
            }
        });

        String partitionKey = StringUtils.isBlank(config.getPartitionKey())
                ? ((Message) value).getMessageProcessingId()
                : config.getPartitionKey();

        int index = Utils
                .toPositive(Utils.murmur2(partitionKey.getBytes(StandardCharsets.UTF_8))) % (partitions.size() - 1);

        return partitions.get(index);
    }
}
