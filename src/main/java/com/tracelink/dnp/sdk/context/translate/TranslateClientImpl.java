package com.tracelink.dnp.sdk.context.translate;

import com.github.jknack.handlebars.Handlebars;
import com.github.jknack.handlebars.helper.StringHelpers;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.solution.SolutionClient;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.Data;
import com.tracelink.dnp.pojos.resourcemanager.resourcev1.LocalizedValueTypeDefinition;
import com.tracelink.dnp.sdk.annotations.js.JsFunction;
import com.tracelink.dnp.sdk.annotations.js.JsParameter;
import com.tracelink.dnp.sdk.annotations.js.JsReturnType;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.solution.SolutionIdCache;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.graalvm.polyglot.HostAccess;

import java.util.*;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Collectors;

public class TranslateClientImpl implements TranslateClient {
    private static final String RESOURCE_REDIS_KEY = "RESOURCE_TABLE:%s";
    private static final String PROMETHEUS_OWNERID = "00000000-0000-0000-0000-000000000000";
    private static final String SOLUTION_KEY_FORMAT_START = "i18n.solution.";
    private static final String APP_KEY_FORMAT = "i18n.app.%s.";
    private static final String KEY_FORMAT_END = ".i18n";
    private static final String APP_KEY_FORMAT_START = "i18n.app.";
    private final RedisClient redisClient;
    private final DnpContextBuilder dnpContextBuilder;
    private final ContextLogger logger;
    private HeadersInternalRequestHeaderV2 headerV2;
    private SolutionClient solutionClient;
    private EventClientRx eventClientRx;
    private EventClient eventClient;

    /**
     * TranslateClientImpl
     *  @param dnpContextBuilder dnpContextBuilder
     * @param solutionClient    solutionClient
     * @param events
     */
    public TranslateClientImpl(DnpContextBuilder dnpContextBuilder, SolutionClient solutionClient, EventClientRx events) {
        this.dnpContextBuilder = dnpContextBuilder;
        this.redisClient = dnpContextBuilder.getRedisClient();
        this.headerV2 = dnpContextBuilder.getHeader();
        this.solutionClient = solutionClient;
        this.logger = dnpContextBuilder.getLogger();
        this.eventClientRx = events;
    }

    /**
     * TranslateClientImpl
     *  @param dnpContextBuilder dnpContextBuilder
     * @param solutionClient    solutionClient
     * @param events
     */
    public TranslateClientImpl(DnpContextBuilder dnpContextBuilder, SolutionClient solutionClient, EventClient events) {
        this.dnpContextBuilder = dnpContextBuilder;
        this.redisClient = dnpContextBuilder.getRedisClient();
        this.headerV2 = dnpContextBuilder.getHeader();
        this.solutionClient = solutionClient;
        this.logger = dnpContextBuilder.getLogger();
        eventClient = events;
    }



    private static Map<String, String> filterResponse(Map<String, String> redisMap) {
        return MapUtils.isNotEmpty(redisMap)
                ? Maps.filterEntries(redisMap, entry -> StringUtils.isNotEmpty(entry.getValue()))
                : Maps.newConcurrentMap();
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
    @JsFunction(description = "perform translate operation on the passed in keys",
            parameters = {
                    @JsParameter(
                            type = Map.class,
                            name = "payload Map",
                            description = "payload with substitution values"
                    ),@JsParameter(
                    type = Arrays.class,
                    name = "keys",
                    description = "resource Keys"
            )},
            returnType = @JsReturnType(type = Map.class, description = "Map of keys, translated values"))
    @HostAccess.Export
    public Map<String, String> translate(Map<String, Object> payload, String... keys) {
        return applyTranslation(keys, Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                payload);
    }

    @Override
    @JsFunction(description = "perform translate operation on the passed in keys",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "language",
                            description = "Target Language"
                    ),
                    @JsParameter(
                            type = String.class,
                            name = "locale",
                            description = "Target Locale"
                    ),
                    @JsParameter(
                            type = Arrays.class,
                            name = "keys",
                            description = "resource Keys"
                    )},
            returnType = @JsReturnType(type = Map.class, description = "Map of keys, translated values"))
    @HostAccess.Export
    public Map<String, String> translate(String language, String locale, String... keys) {
        return applyTranslation(keys, Optional.empty(), Optional.ofNullable(language),
                Optional.empty(), Optional.ofNullable(locale), Collections.emptyMap());
    }

    @Override
    @JsFunction(description = "perform translate operation on the passed in keys",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "language",
                            description = "Target language"
                    ),
                    @JsParameter(
                            type = String.class,
                            name = "locale",
                            description = "Target locale"
                    ),
                    @JsParameter(
                            type = Map.class,
                            name = "payload",
                            description = "payload with substitution values"
                    ),
                    @JsParameter(
                            type = Arrays.class,
                            name = "keys",
                            description = "resource Keys"
                    )},
            returnType = @JsReturnType(type = Map.class, description = "Map of keys, translated values"))
    @HostAccess.Export
    public Map<String, String> translate(String language, String locale, Map<String, Object> payload, String... keys) {
        return applyTranslation(keys, Optional.empty(), Optional.ofNullable(language),
                Optional.empty(), Optional.ofNullable(locale), payload);
    }

    @Override
    @JsFunction(description = "perform translate operation on the passed in keys",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "solutionId",
                            description = "target solutionId"
                    ),
                    @JsParameter(
                            type = String.class,
                            name = "applicationName",
                            description = "target applicationName"
                    ),
                    @JsParameter(
                            type = String.class,
                            name = "language",
                            description = "Target language"
                    ),
                    @JsParameter(
                            type = String.class,
                            name = "locale",
                            description = "Target locale"
                    ),
                    @JsParameter(
                            type = Arrays.class,
                            name = "keys",
                            description = "resource Keys"
                    )},
            returnType = @JsReturnType(type = Map.class, description = "Map of keys, translated values"))
    @HostAccess.Export
    public Map<String, String> translate(String solutionId, String applicationName, String language, String locale,
                                         String... keys) {
        return applyTranslation(keys, Optional.ofNullable(applicationName), Optional.ofNullable(language),
                Optional.ofNullable(solutionId), Optional.ofNullable(locale), Collections.emptyMap());
    }


    @Override
    @JsFunction(description = "perform translate operation on the passed in keys",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "solutionId",
                            description = "target solutionId"
                    ),
                    @JsParameter(
                            type = String.class,
                            name = "applicationName",
                            description = "target applicationName"
                    ),
                    @JsParameter(
                            type = String.class,
                            name = "language",
                            description = "Target language"
                    ),
                    @JsParameter(
                            type = String.class,
                            name = "locale",
                            description = "Target locale"
                    ),
                    @JsParameter(
                            type = Map.class,
                            name = "payloadMap",
                            description = "payload with substitution values"
                    ),
                    @JsParameter(
                            type = Arrays.class,
                            name = "keys",
                            description = "resource Keys"
                    )},
            returnType = @JsReturnType(type = Map.class, description = "Map of keys, translated values"))
    @HostAccess.Export
    public Map<String, String> translate(String solutionId, String applicationName, String language, String locale,
                                         Map<String, Object> payload, String... keys) {
        return applyTranslation(keys, Optional.ofNullable(applicationName), Optional.ofNullable(language),
                Optional.ofNullable(solutionId), Optional.ofNullable(locale), payload);
    }

    private Map<String, String> applyTranslation(String[] keys, Optional<String> appName, Optional<String> lang,
                                                 Optional<String> solId, Optional<String> local,
                                                 Map<String, Object> payload) {
        String language = lang.isEmpty() ? headerV2.getLocalizationCode() : lang.get();
        String locale = local.isEmpty() ? "default" : local.get();
        String applicationName = appName.isEmpty() ? headerV2.getContext().getAppName() : appName.get();
        String solutionId = solId.isEmpty() ? solutionClient.id() : solId.get();
        AtomicReference<String> rootSolutionId = new AtomicReference<>("rootDefault");
        if (Objects.isNull(eventClient)) {
            SolutionIdCache.getSolutionId(applicationName, PROMETHEUS_OWNERID, PROMETHEUS_OWNERID,
                    eventClientRx, dnpContextBuilder.getLogger())
                    .doOnSuccess(rootSolutionId::set)
                    .doOnError(ign -> dnpContextBuilder.getLogger()
                            .error("No Root solution found using default value"));

        } else {
            rootSolutionId.set(SolutionIdCache.getSolutionId(applicationName, PROMETHEUS_OWNERID, PROMETHEUS_OWNERID,
                    eventClient, dnpContextBuilder.getLogger()).orElse("rootDefault"));
        }

        Map<String, String> resourceKeyValueMap = getResourceValuesFromRedis(List.of(keys), solutionId, applicationName,
                rootSolutionId.get());
        if (MapUtils.isNotEmpty(payload)) {
            payload = Maps.newHashMap(payload);
            payload.put("locale", locale);
        }
        return Try
                .ofNullable(getTranslations(keys, resourceKeyValueMap, language,applicationName,payload))
                .getOrElseGet(ign -> new HashMap<>());
    }

    private Map<String, String> getTranslations(String[] keys, Map<String, String> resourceKeyValueMap,
                                                String language, String appName,
                                                Map<String, Object> payload) {
        return Arrays.stream(keys)
                .map(key -> {
                    String redisKey = reverseComputeRedisKey(key, appName,
                            !checkIfKeysHaveRootSolnKeys(List.of(key)));
                    String translatedValue = resourceKeyValueMap.containsKey(redisKey)
                            ? resolveRedisTranslation(resourceKeyValueMap.get(redisKey), key, language)
                            : logWarningReturnKey(key);
                    if (MapUtils.isNotEmpty(payload)) {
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
        return StringUtils.isEmpty(encodedResourceValue) ? key : Json.decodeValue(encodedResourceValue, Data.class)
                .onFailure(err -> logger.error("Error while decoding value to LocalizedValueTypeDefinition", err))
                .getOrElseGet(ign -> new Data())
                .getLocalizedValues()
                .stream()
                .filter(localizedValueTypeDefinition -> localizedValueTypeDefinition.getLanguage().equals(language))
                .map(LocalizedValueTypeDefinition::getValue)
                .findFirst()
                .orElseGet(() -> {
                    logger.warn("language {} not present in the redis table, skipping translation for key {}",
                            language, key);
                    return key;
                });
    }

    private Try<String> applyTemplate(Handlebars handleBars,String value, Map<String, Object> payload){
        return Try.of(() -> handleBars.compileInline(value))
                .mapTry(template -> template.apply(payload))
                .onFailure(err -> this.dnpContextBuilder.getLogger()
                        .error("!!! Warning Payload Substitution failed: ", err));
    }


    private String payloadSubstitution(String value, Map<String, Object> payload) {
        Handlebars handleBars = new Handlebars();
        StringHelpers.register(handleBars);
        Map<String,Object> defaultPayload = Maps.newHashMap();
        defaultPayload.putAll(payload);
        defaultPayload.put("locale", Locale.getDefault().toString());
        return applyTemplate(handleBars,value,payload)
                .recoverWith(throwable -> applyTemplate(handleBars,value,defaultPayload))
                .orElse(value);
    }

    private Map<String, String> getResourceValuesFromRedis(List<String> keys, String solnId, String appName,
                                                           String rootSolnId) {
        String tableName = String.format(RESOURCE_REDIS_KEY, solnId);
        Map<String, String> resourceMap = new HashMap<>();
        String rootSolutionTable = String.format(RESOURCE_REDIS_KEY, rootSolnId);
        if (checkIfKeysHaveRootSolnKeys(keys)) {
            resourceMap.putAll(getValuesFromTable(keys,appName,rootSolutionTable,false));
        }
        resourceMap.putAll(getValuesFromTable(keys,appName,tableName,true));
        return resourceMap;
    }

    private Map<String, String> getValuesFromTable(List<String> keys, String appName,
                                                   String tableName, boolean isSoln) {
        return ScheduledRxUtils.tryFromSingle(getValuesFromRedis(keys, appName, tableName, isSoln))
                .onFailure(error -> logger.error("Error while retrieving key-values {} from redis hash key {}",
                        keys, tableName, error))
                .orElse(new HashMap<>());
    }

    private boolean checkIfKeysHaveRootSolnKeys(List<String> keys) {
        return keys.stream().anyMatch(key -> StringUtils.startsWithIgnoreCase(key, APP_KEY_FORMAT_START)
                && StringUtils.endsWithIgnoreCase(key,KEY_FORMAT_END));
    }

    private Single<Map<String, String>> getValuesFromRedis(List<String> keys, String appName,
                                                           String tableName, boolean isSoln) {
        List<String> convertedKeys;
        convertedKeys = keys.stream().map(key -> reverseComputeRedisKey(key, appName, isSoln))
                .filter(StringUtils::isNotBlank)
                .distinct().collect(Collectors.toList());
        return convertedKeys.isEmpty() ? Single.just(Maps.newHashMap()) :
                redisClient.rxGetMultiHashFieldValue(tableName, convertedKeys)
                .map(TranslateClientImpl::filterResponse);

    }


    private String reverseComputeRedisKey(String key, String appName, boolean isSoln) {
        return isSoln ? Optional.ofNullable(StringUtils
                .substringBetween(key, SOLUTION_KEY_FORMAT_START, KEY_FORMAT_END)).orElse("")
                : Optional.ofNullable(StringUtils
                .substringBetween(key, String.format(APP_KEY_FORMAT, appName), KEY_FORMAT_END)).orElse("");
    }
}