package com.tracelink.dnp.sdk.context.translate;

import com.github.jknack.handlebars.Handlebars;
import com.github.jknack.handlebars.helper.StringHelpers;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.utils.functional.Try;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.graalvm.polyglot.HostAccess;
import org.jetbrains.annotations.NotNull;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

public class TranslateClientImpl implements TranslateClient {
    private static final String RESOURCE_REDIS_KEY = "RESOURCE_MANAGER_TABLE";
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
    @HostAccess.Export
    public Map<String, String> translate(String... keys) {
        return applyTranslation(keys);
    }

    @Override
    @HostAccess.Export
    public Map<String, String> translate(Map<String, Object> payload, String... keys) {
        return applyTranslationWithSubstitution(keys, payload);
    }

    @Override
    @HostAccess.Export
    public Map<String, String> translate(String language, String locale, String... keys) {
        return null;
    }

    @Override
    @HostAccess.Export
    public Map<String, String> translate(String language, String locale, Map<String, Object> payload, String... keys) {
        return null;
    }

    @Override
    @HostAccess.Export
    public Map<String, String> translate(String solutionId, String applicationName, String language, String locale,
                                         String... keys) {
        return null;
    }

    @Override
    @HostAccess.Export
    public Map<String, String> translate(String solutionId, String applicationName, String language, String locale,
                                         Map<String, Object> payload, String... keys) {
        return null;
    }

    private Map<String, String> applyTranslation(String[] keys) {
        Map<String, String> resourceKeyValueMap = getResourceValuesFromRedis(List.of(keys));
        String applicationName = headerV2.getContext().getAppName();
        String language = headerV2.getLocalizationCode();
        String solutionId = solutionClient.id();
        return Try.ofNullable(getTranslations(keys, resourceKeyValueMap, applicationName, language, solutionId))
                .getOrElseGet(ign -> new HashMap<>());
    }

    private Map<String, String> getTranslations(String[] keys, Map<String, String> resourceKeyValueMap,
                                           String applicationName, String language, String solutionId) {
        return Arrays.stream(keys)
                .map(key -> {
                    String redisKey = StringUtils.join(solutionId, ".", applicationName, ".", key, ".",
                            language);
                    return Pair.of(key, resourceKeyValueMap.get(redisKey));
                }).collect(Collectors.toMap(Pair::getKey, Pair::getValue));
    }

    private Map<String, String> applyTranslationWithSubstitution(String[] keys,
                                                                 Map<String, Object> payload) {
        Map<String, String> resourceKeyValueMap = getResourceValuesFromRedis(List.of(keys));
        String applicationName = headerV2.getContext().getAppName();
        String language = headerV2.getLocalizationCode();
        String solutionId = solutionClient.id();
        return Arrays.stream(keys)
                .map(key -> {
                    String redisKey = StringUtils.join(solutionId, ".", applicationName, ".", key, ".",
                            language);
                    return Pair.of(key, payloadSubstitution(resourceKeyValueMap.get(redisKey), payload));
                }).collect(Collectors.toMap(Pair::getKey, Pair::getValue));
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