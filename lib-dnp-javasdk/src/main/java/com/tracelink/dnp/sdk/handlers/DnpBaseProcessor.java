package com.tracelink.dnp.sdk.handlers;

import com.google.common.collect.Lists;
import com.jayway.jsonpath.Configuration;
import com.jayway.jsonpath.DocumentContext;
import com.jayway.jsonpath.JsonPath;
import com.jayway.jsonpath.ParseContext;
import com.jayway.jsonpath.spi.json.JacksonJsonProvider;
import com.jayway.jsonpath.spi.mapper.JacksonMappingProvider;
import com.tracelink.dnp.api.configuration.BusinessContextConfiguration;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.sdk.logging.ContextKeys;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.vertx.core.json.Json;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.stream.Collectors;

public class DnpBaseProcessor {

    protected static final ParseContext PARSE_CONTEXT;
    protected ContextLogger defaultLogger;
    protected BusinessContextConfiguration businessContextCfg;

    static {
        Configuration jpConfig = Configuration.builder()
                .jsonProvider(new JacksonJsonProvider())
                .mappingProvider(new JacksonMappingProvider())
                .build();

        PARSE_CONTEXT = JsonPath.using(jpConfig);
    }

    protected BusinessContextConfiguration parseBusinessContextConfiguration(JsonObject config) {
        String path = "logging." + ContextKeys.BUSINESS_CONTEXT;
        return Try.of(() -> config.at(path, BusinessContextConfiguration.class))
                .filter(Objects::nonNull)
                .getOrElseGet(ex -> {
                    if (!(ex instanceof NoSuchElementException)) {
                        defaultLogger.error("Failed to parse logging.businessContext config", ex);
                    }
                    return new BusinessContextConfiguration();
                });
    }

    protected List<BusinessContextConfiguration.Rule> getLogConfig(String topicName) {
        List<BusinessContextConfiguration.Rule> rulesForTopicName =
                businessContextCfg.getOrDefault(topicName, Lists.newArrayList());

        if (CollectionUtils.isNotEmpty(rulesForTopicName)) {
            return rulesForTopicName;
        }

        String nonVersionTopicName = topicName.replaceAll("^(.*)(:v\\d)$", "$1");
        if (topicName.equals(nonVersionTopicName)) {
            return rulesForTopicName;
        }

        return businessContextCfg.getOrDefault(nonVersionTopicName, Lists.newArrayList());
    }

    protected void setBusinessContextLog(ContextLogger logger,  String topic, Object payload) {
        List<BusinessContextConfiguration.Rule> rules = getLogConfig(topic);
        if (!rules.isEmpty()) {
            DocumentContext context = PARSE_CONTEXT.parse(Json.encode(payload));
            Map<String, String> businessContext =
                    rules.stream()
                            .filter(rule -> StringUtils.isNoneEmpty(rule.getName(), rule.getExpression()))
                            .map(rule -> Pair.of(rule.getName(),
                                    Try.of(() -> context.read(rule.getExpression())).getOrElseGet(ex -> null)))
                            .filter(pair -> Objects.nonNull(pair.getRight()))
                            .collect(Collectors.toMap(Pair::getLeft, pair -> pair.getRight().toString()));
            logger.addBusinessContext(businessContext);
        }
    }
}
