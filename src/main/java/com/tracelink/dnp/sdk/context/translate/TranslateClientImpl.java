package com.tracelink.dnp.sdk.context.translate;

import com.github.jknack.handlebars.Handlebars;
import com.github.jknack.handlebars.helper.StringHelpers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.LocalizedValueTypeDefinition;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import com.tracelink.dnp.utils.parser.TypeReferences;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.graalvm.polyglot.HostAccess;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;

public class TranslateClientImpl implements TranslateClient {
    private static final String RESOURCE_REDIS_KEY = "RESOURCE_MANAGER_TABLE";
    private static final String DELIMITER = ".";
    private final RedisClient redisClient;
    private final DnpContextBuilder dnpContextBuilder;
    private final ContextLogger logger;
    private HeadersInternalRequestHeaderV2 headerV2;
    private SolutionClient solutionClient;

    /**
     * TranslateClientImpl
     *
     * @param dnpContextBuilder dnpContextBuilder
     * @param solutionClient    solutionClient
     */
    public TranslateClientImpl(DnpContextBuilder dnpContextBuilder, SolutionClient solutionClient) {
        this.dnpContextBuilder = dnpContextBuilder;
        this.redisClient = dnpContextBuilder.getRedisClient();
        this.headerV2 = dnpContextBuilder.getHeader();
        this.solutionClient = solutionClient;
        this.logger = dnpContextBuilder.getLogger();
    }

    @Override
    @JsFunction(description = "perform translate operation on the passed in keys",
            parameters = {
                    @JsParameter(
                            type = Arrays.class,
                            name = "keys",
                            description = "resource Keys"
                    )},
            returnType = @JsReturnType(type = Map.class, description = "Map of keys, translated values"))
    @HostAccess.Export
    public Map<String, String> translate(String... keys) {
        return applyTranslation(keys, Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                Collections.emptyMap());
    }

    @Override
    @HostAccess.Export
    public Map<String, String> translate(Map<String, Object> payload, String... keys) {
        return applyTranslation(keys, Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                payload);
    }

    @Override
    @HostAccess.Export
    public Map<String, String> translate(String language, String locale, String... keys) {
        return applyTranslation(keys, Optional.empty(), Optional.ofNullable(language),
                Optional.empty(), Optional.ofNullable(locale), Collections.emptyMap());
    }

    @Override
    @HostAccess.Export
    public Map<String, String> translate(String language, String locale, Map<String, Object> payload, String... keys) {
        return applyTranslation(keys, Optional.empty(), Optional.ofNullable(language),
                Optional.empty(), Optional.ofNullable(locale), payload);
    }

    @Override
    @HostAccess.Export
    public Map<String, String> translate(String solutionId, String applicationName, String language, String locale,
                                         String... keys) {
        return applyTranslation(keys, Optional.ofNullable(applicationName), Optional.ofNullable(language),
                Optional.ofNullable(solutionId), Optional.ofNullable(locale), Collections.emptyMap());
    }


    @Override
    @HostAccess.Export
    public Map<String, String> translate(String solutionId, String applicationName, String language, String locale,
                                         Map<String, Object> payload, String... keys) {
        return applyTranslation(keys, Optional.ofNullable(applicationName), Optional.ofNullable(language),
                Optional.ofNullable(solutionId), Optional.ofNullable(locale), payload);
    }

    private Map<String, String> applyTranslation(String[] keys, Optional<String> appName, Optional<String> lang,
                                                 Optional<String> solId, Optional<String> local,
                                                 Map<String, Object> payload) {
        Map<String, String> resourceKeyValueMap = getResourceValuesFromRedis(List.of(keys));
        String applicationName = appName.isEmpty() ? headerV2.getContext().getAppName() : appName.get();
        String language = lang.isEmpty() ? headerV2.getLocalizationCode() : lang.get();
        String locale = lang.isEmpty() ? headerV2.getContext().getAuthzToken() : lang.get();
        String solutionId = solId.isEmpty() ? solutionClient.id() : solId.get();
        return Try
                .ofNullable(getTranslations(keys, resourceKeyValueMap, applicationName, language, solutionId, payload))
                .getOrElseGet(ign -> new HashMap<>());
    }

    private Map<String, String> getTranslations(String[] keys, Map<String, String> resourceKeyValueMap,
                                                String applicationName, String language, String solutionId,
                                                Map<String, Object> payload) {
        return Arrays.stream(keys)
                .map(key -> {
                    String redisKey = StringUtils.join(solutionId, DELIMITER, applicationName, DELIMITER, key);
                    String translatedValue = resourceKeyValueMap.containsKey(redisKey)
                            ? resolveRedisTranslation(resourceKeyValueMap.get(redisKey), key, language)
                            : logWarningReturnKey(key);
                    if (!payload.isEmpty()) {
                        translatedValue = payloadSubstitution(translatedValue, payload);
                    }
                    return Pair.of(key, translatedValue);
                }).collect(Collectors.toMap(Pair::getKey, Pair::getValue));
    }

    private String logWarningReturnKey(String key) {
        logger.warn("Resource Key {} not present in the redis table, skipping translation", key);
        return key;
    }

    private String resolveRedisTranslation(String encodedResourceValue, String key, String language) {
        return Json.decodeValue(encodedResourceValue, TypeReferences.LIST_OBJECT)
                .onFailure(err -> logger.error("Error while decoding value to LocalizedValueTypeDefinition", err))
                .getOrElseGet(ign -> new ArrayList<>())
                .stream()
                .map(localizedValue -> Json.encode(localizedValue)
                        .flatMap(localizedValTypeDef -> Json.decodeValue(localizedValTypeDef,
                                LocalizedValueTypeDefinition.class)
                                .onFailure(err -> logger
                                        .error("Error while decoding value to LocalizedValueTypeDefinition", err)))
                        .getOrElseGet(err -> new LocalizedValueTypeDefinition()))
                .filter(localizedValueTypeDefinition -> localizedValueTypeDefinition.getLanguage().equals(language))
                .map(LocalizedValueTypeDefinition::getValue)
                .findFirst()
                .orElseGet(() -> {
                    logger.warn("language {} not present in the redis table, skipping translation for key {}",
                            language, key);
                    return key;
                });
    }


    private String payloadSubstitution(String value, Map<String, Object> payload) {
        Handlebars handleBars = new Handlebars();
        StringHelpers.register(handleBars);
        return Try.of(() -> handleBars.compileInline(value))
                .mapTry(template -> template.apply(payload))
                .onFailure(err -> this.dnpContextBuilder.getLogger().error("!!! Warning Payload Substitution failed: ",
                        err))
                .getOrElseGet(ign -> value);

    }

    private Map<String, String> getResourceValuesFromRedis(List<String> keys) {
        return ScheduledRxUtils.tryFromSingle(getValuesFromRedis(keys))
                .onFailure(error ->
                        logger.error("Error while retrieving multiple key-values {} from redis hash key {}",
                                keys, RESOURCE_REDIS_KEY, error))
                .getOrElseGet(ign -> new HashMap<>());
    }

    private Single<Map<String, String>> getValuesFromRedis(List<String> keys) {
        return redisClient.rxGetMultiHashFieldValue(RESOURCE_REDIS_KEY, keys);
    }
}