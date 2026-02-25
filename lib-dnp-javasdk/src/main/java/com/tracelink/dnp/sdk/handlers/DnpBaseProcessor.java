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
import com.tracelink.dnp.common.pubsub.CommonTopics;
import com.tracelink.dnp.common.pubsub.VerticleMessenger;
import com.tracelink.dnp.sdk.context.ModuleContext;
import com.tracelink.dnp.sdk.logging.ContextKeys;
import com.tracelink.dnp.sdk.utils.ModuleCollection;
import com.tracelink.dnp.sdk.utils.Utils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.JsonObject;
import io.reactivex.Completable;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;

import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

public class DnpBaseProcessor {

    protected static final ParseContext PARSE_CONTEXT;
    protected final ModuleContext moduleContext;
    protected JsonObject moduleConfig;
    protected ContextLogger defaultLogger;
    protected BusinessContextConfiguration businessContextCfg;

    static {
        Configuration jpConfig = Configuration.builder()
                .jsonProvider(new JacksonJsonProvider(Json.IMPL.getMapper()))
                .mappingProvider(new JacksonMappingProvider(Json.IMPL.getMapper()))
                .build();

        PARSE_CONTEXT = JsonPath.using(jpConfig);
    }

    /**
     * Construct DnpBaseProcessor.
     *
     * @param moduleContext - Module context
     * @param config        - Module config
     * @param licensePlate  - Logging license plate
     */
    protected DnpBaseProcessor(ModuleContext moduleContext, JsonObject config, String licensePlate) {
        this.moduleContext = moduleContext;
        this.moduleConfig = config;
        this.defaultLogger = Utils.createStartUpLogger(this.getClass(), licensePlate, moduleContext);
        this.businessContextCfg = parseBusinessContextConfiguration(moduleConfig);

        VerticleMessenger messenger = ModuleCollection.getItem(moduleContext, VerticleMessenger.class);
        Optional.ofNullable(messenger)
                .ifPresent(msgr -> msgr.subscribe(CommonTopics.APP_CONFIG_CHANGE, this::onConfigChange));
    }

    /**
     * Process config change message.
     *
     * @param data - New config data
     * @return Completable
     */
    protected Completable onConfigChange(JsonObject data) {
        return Completable.fromAction(() -> {
            this.moduleConfig = data;
            this.businessContextCfg = parseBusinessContextConfiguration(data);
        });
    }

    /**
     * Set the business context of the logger using data from the payload.
     *
     * @param logger  - Context logger
     * @param topic   - Event or message topic
     * @param payload - Payload
     */
    protected void setBusinessContextLog(ContextLogger logger,  String topic, Object payload) {
        List<BusinessContextConfiguration.Rule> rules = getLogConfig(topic);
        if (!rules.isEmpty()) {
            DocumentContext context = PARSE_CONTEXT.parse(Json.encode(payload).orElseThrow(RuntimeException::new));
            Map<String, String> businessContext =
                    rules.stream()
                            .filter(rule -> StringUtils.isNoneEmpty(rule.getName(), rule.getExpression()))
                            .map(rule -> Pair.of(rule.getName(),
                                    Try.of(() -> context.read(rule.getExpression())).getOrElseGet(ex -> null)))
                            .filter(pair -> Objects.nonNull(pair.getRight()))
                            .collect(Collectors.toMap(Pair::getLeft,
                                    pair -> pair.getRight().toString(),
                                    (value1, value2) -> value1.equals(value2)
                                            ? value1
                                            : String.join(",", value1,value2)));
            logger.addBusinessContext(businessContext);
        }
    }

    private BusinessContextConfiguration parseBusinessContextConfiguration(JsonObject config) {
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
        // Look for a configuration of form topicName:version
        List<BusinessContextConfiguration.Rule> rulesForTopicName =
                businessContextCfg.getOrDefault(topicName, Lists.newArrayList());

        if (CollectionUtils.isNotEmpty(rulesForTopicName)) {
            return rulesForTopicName;
        }

        // Look for a configuration of form topicName
        String nonVersionTopicName = topicName.replaceAll("^(.*)(:v\\d)$", "$1");
        if (topicName.equals(nonVersionTopicName)) {
            return rulesForTopicName;
        }

        return businessContextCfg.getOrDefault(nonVersionTopicName, Lists.newArrayList());
    }
}
