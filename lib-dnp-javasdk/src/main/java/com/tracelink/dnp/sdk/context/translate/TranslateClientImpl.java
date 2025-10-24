package com.tracelink.dnp.sdk.context.translate;

import com.github.jknack.handlebars.Context;
import com.github.jknack.handlebars.Handlebars;
import com.github.jknack.handlebars.helper.ConditionalHelpers;
import com.github.jknack.handlebars.helper.StringHelpers;
import com.github.jknack.handlebars.internal.lang3.LocaleUtils;
import com.google.common.collect.Maps;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.translate.TranslateClient;
import com.tracelink.dnp.api.context.transport.EventClient;
import com.tracelink.dnp.api.context.transport.rx.EventClientRx;
import com.tracelink.dnp.pojos.resourcemanager.resourcev2.Data;
import com.tracelink.dnp.pojos.resourcemanager.resourcev2.LocalizedValueTypeDefinition;
import com.tracelink.dnp.polyglot.docs.annotations.JsClass;
import com.tracelink.dnp.polyglot.docs.annotations.JsFunction;
import com.tracelink.dnp.polyglot.docs.annotations.JsParameter;
import com.tracelink.dnp.polyglot.docs.annotations.JsReturnType;
import com.tracelink.dnp.sdk.context.DnpContextBuilder;
import com.tracelink.dnp.sdk.context.solution.SolutionIdCache;
import com.tracelink.dnp.sdk.models.GenericTLObject;
import com.tracelink.dnp.sdk.redis.RedisClient;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.sdk.utils.ScheduledRxUtils;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import org.apache.commons.collections4.MapUtils;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.tuple.Pair;
import org.graalvm.polyglot.HostAccess;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

@JsClass(displayName = "TranslateClient")
public class TranslateClientImpl implements TranslateClient {
    private static final String RESOURCE_REDIS_KEY = "RESOURCE_TABLE:{%s}";
    private static final String SOLUTION_KEY_FORMAT_START = "i18n.solution.";
    private static final String KEY_FORMAT_END = ".i18n";
    private static final String DEFAULT_LOCALE = Locale.getDefault().toString();
    private static final String DEFAULT_LANG = "en-US";
    private static final String APP_KEY_FORMAT = "i18n.app.%s.";
    private static final String APP_KEY_FORMAT_START = "i18n.app.";
    private final RedisClient redisClient;
    private final ContextLogger logger;
    private final String solutionId;
    private final String dataspace;
    private final boolean ignoreSolutionIdLookupException;
    private EventClientRx eventClientRx;
    private EventClient eventClient;
    private final String locale;
    private final String language;

    /**
     * TranslateClientImpl
     * @param dnpContextBuilder                 dnpContextBuilder
     * @param solutionId                        solutionId
     * @param dataspace                         dataspace
     * @param ignoreSolutionIdLookupException   ignoreSolutionIdLookupException
     * @param events                            rxEventClient
     * @param locale                            locale decoded from the auth token
     * @param language                          language decoded from the auth token
     */
    public TranslateClientImpl(DnpContextBuilder dnpContextBuilder, String solutionId,
                               String dataspace, boolean ignoreSolutionIdLookupException,
                               EventClientRx events, String locale,
                               String language) {
        this.dataspace = dataspace;
        this.ignoreSolutionIdLookupException = ignoreSolutionIdLookupException;
        this.locale = StringUtils.defaultIfBlank(locale, DEFAULT_LOCALE);
        this.language = StringUtils.defaultIfBlank(language, DEFAULT_LANG);
        this.redisClient = dnpContextBuilder.getRedisClient();
        this.solutionId = solutionId;
        this.logger = dnpContextBuilder.getLogger();
        this.eventClientRx = events;
    }

    /**
     * TranslateClientImpl
     *  @param redisClient                      redisClient
     * @param solutionId                        solutionId
     * @param dataspace                         dataspace
     * @param ignoreSolutionIdLookupException   ignoreSolutionIdLookupException
     * @param contextLogger                     logger
     * @param events                            rxEventClient
     * @param locale                            locale decoded from the auth token
     * @param language                          language decoded from the auth token
     */
    public TranslateClientImpl(RedisClient redisClient,
                               String solutionId,
                               String dataspace,
                               boolean ignoreSolutionIdLookupException, ContextLogger contextLogger,
                               EventClientRx events,
                               String locale, String language) {
        this.dataspace = dataspace;
        this.ignoreSolutionIdLookupException = ignoreSolutionIdLookupException;
        this.locale = StringUtils.defaultIfBlank(locale, DEFAULT_LOCALE);
        this.language = StringUtils.defaultIfBlank(language, DEFAULT_LANG);
        this.redisClient = redisClient;
        this.solutionId = solutionId;
        this.logger = contextLogger;
        this.eventClientRx = events;
    }

    /**
     * TranslateClientImpl
     *  @param redisClient                      redisClient
     * @param solutionId                        solutionId
     * @param dataspace                         dataspace
     * @param ignoreSolutionIdLookupException   ignoreSolutionIdLookupException
     * @param contextLogger                     logger
     * @param events                            nonRxEventClient
     * @param locale                            locale decoded from the auth token
     * @param language                          language decoded from the auth token
     */
    public TranslateClientImpl(RedisClient redisClient,
                               String solutionId, String dataspace,
                               boolean ignoreSolutionIdLookupException,
                               ContextLogger contextLogger,
                               EventClient events,
                               String locale, String language) {
        this.dataspace = dataspace;
        this.ignoreSolutionIdLookupException = ignoreSolutionIdLookupException;
        this.locale = StringUtils.defaultIfBlank(locale, DEFAULT_LOCALE);
        this.language = StringUtils.defaultIfBlank(language, DEFAULT_LANG);
        this.redisClient = redisClient;
        this.solutionId = solutionId;
        this.logger = contextLogger;
        this.eventClient = events;
    }

    /**
     * TranslateClientImpl
     * @param dnpContextBuilder dnpContextBuilder
     * @param solutionId    solutionClient
     * @param ignoreSolutionIdLookupException ignoreSolutionIdLookupException
     * @param dataspace     dataspace
     * @param events nonRxEventClient
     * @param locale locale decoded from the auth token
     * @param language language decoded from the auth token
     */
    public TranslateClientImpl(DnpContextBuilder dnpContextBuilder, String solutionId,
                               String dataspace,
                               boolean ignoreSolutionIdLookupException,
                               EventClient events,
                               String locale, String language) {
        this.ignoreSolutionIdLookupException = ignoreSolutionIdLookupException;
        this.dataspace = dataspace;
        this.locale = StringUtils.defaultIfBlank(locale, DEFAULT_LOCALE);
        this.language = StringUtils.defaultIfBlank(language, DEFAULT_LANG);
        this.redisClient = dnpContextBuilder.getRedisClient();
        this.solutionId = solutionId;
        this.logger = dnpContextBuilder.getLogger();
        eventClient = events;
    }

    private static Map<String, String> filterResponse(Map<String, String> redisMap) {
        return MapUtils.isNotEmpty(redisMap)
                ? Maps.filterEntries(redisMap, entry -> StringUtils.isNotEmpty(entry.getValue()))
                : Maps.newConcurrentMap();
    }

    private static String sanitizedIETFCode(String code) {
        return StringUtils.replace(code, "-", "_");
    }

    @JsFunction(description = "perform translate operation on the passed in keys",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "keys",
                            description = "resource Keys"
                    )},
            returnType = @JsReturnType(type = TLMap.class, description = "Map of keys, translated values"))
    @HostAccess.Export
    @Override
    public Map<String, String> translate(String... keys) {
        return applyTranslation(keys, this.language, this.solutionId, this.locale, Collections.emptyMap());
    }

    @JsFunction(description = "perform translate operation on the passed in keys",
            parameters = {
                    @JsParameter(
                            type = GenericTLObject.class,
                            name = "payload",
                            description = "payload with substitution values"
                    ),
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "keys",
                            description = "resource Keys"
                    )},
            returnType = @JsReturnType(type = TLMap.class, description = "Map of keys, translated values"))
    @HostAccess.Export
    @Override
    public Map<String, String> translate(Map<String, Object> payload, String... keys) {
        return applyTranslation(keys, this.language, this.solutionId, this.locale, payload);
    }

    @JsFunction(description = "perform translate operation on the passed in keys",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "language",
                            description = "Target Language"
                    ),
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "keys",
                            description = "resource Keys"
                    )},
            returnType = @JsReturnType(type = TLMap.class, description = "Map of keys, translated values"))
    @HostAccess.Export
    @Override
    public Map<String, String> translate(String language, String... keys) {
        return applyTranslation(keys, language, this.solutionId, this.locale, Collections.emptyMap());
    }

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
                            type = GenericTLObject.class,
                            name = "payload",
                            description = "payload with substitution values"
                    ),
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "keys",
                            description = "resource Keys"
                    )},
            returnType = @JsReturnType(type = TLMap.class, description = "Map of keys, translated values"))
    @HostAccess.Export
    @Override
    public Map<String, String> translate(String language, String locale, Map<String, Object> payload, String... keys) {
        return applyTranslation(keys, language, this.solutionId, locale, payload);
    }

    @JsFunction(description = "perform translate operation on the passed in keys",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "solutionId",
                            description = "target solutionId"
                    ),
                    @JsParameter(
                            type = String.class,
                            name = "language",
                            description = "Target language"
                    ),
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "keys",
                            description = "resource Keys"
                    )},
            returnType = @JsReturnType(type = TLMap.class, description = "Map of keys, translated values"))
    @HostAccess.Export
    @Override
    public Map<String, String> translate(String solutionId, String language, String... keys) {
        return applyTranslation(keys, language, solutionId, this.locale, Collections.emptyMap());
    }

    @JsFunction(description = "perform translate operation on the passed in keys",
            parameters = {
                    @JsParameter(
                            type = String.class,
                            name = "solutionId",
                            description = "target solutionId"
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
                            type = GenericTLObject.class,
                            name = "payload",
                            description = "payload with substitution values"
                    ),
                    @JsParameter(
                            type = String.class,
                            isArray = true,
                            name = "keys",
                            description = "resource Keys"
                    )},
            returnType = @JsReturnType(type = TLMap.class, description = "Map of keys, translated values"))
    @HostAccess.Export
    @Override
    public Map<String, String> translate(String solutionId,
                                         String language,
                                         String locale,
                                         Map<String, Object> payload,
                                         String... keys) {
        return applyTranslation(keys, language, solutionId, locale, payload);
    }

    private Map<String, String> applyTranslation(String[] keys, String language,
                                                 String solutionId, String locale,
                                                 Map<String, Object> payload) {
        locale = StringUtils.replace(locale,"-", "_");
        List<String> appNames = Arrays.stream(keys)
                .filter(key -> checkIfKeysHaveRootSolnKeys(List.of(key)))
                .map(rootSolnKey -> StringUtils.substringBetween(rootSolnKey, APP_KEY_FORMAT_START, "."))
                .distinct()
                .collect(Collectors.toList());

        Map<String, String> rootSolutionId = Objects.isNull(eventClient)
                ? appNames.stream().filter(StringUtils::isNotEmpty)
                .map(this::getRootSolutionsRx)
                .collect(Collectors.toMap(Pair::getLeft, Pair::getRight))
                : appNames.stream().filter(StringUtils::isNotEmpty)
                .map(this::getRootSolutionsNonRx)
                .collect(Collectors.toMap(Pair::getLeft, Pair::getRight));
        //  With TLNK-48776, TLNK-58895:validate language/locale string
        //  --- if null OR empty, use user token's language/locale
        //  --- if invalid IETF, use default language/locale
        var internalLanguage = StringUtils.isNotEmpty(language) ? language : this.language;
        internalLanguage = validIETFOrDefaultLanguage(internalLanguage);

        var internalLocale = StringUtils.isNotEmpty(locale) ? locale : this.locale;
        internalLocale = validIETFOrDefaultLocale(internalLocale);

        logger.debug("Translate Client: Language:{} locale:{} appNames:{} solutionId:{} rootSolutionIds:{} keys:{}",
                internalLanguage, internalLocale, appNames, solutionId, rootSolutionId, Arrays.toString(keys));
        Map<String, String> resourceKeyValueMap = getResourceValuesFromRedis(List.of(keys),
                solutionId);
        Map<String, String> rootSolnResourceKeyValueMap = new HashMap<>();
        if (checkIfKeysHaveRootSolnKeys(Arrays.asList(keys))) {
            rootSolutionId.forEach((key, value) -> rootSolnResourceKeyValueMap
                    .putAll(getValuesFromRedis(getRootKeysKeys(Arrays.asList(keys)),
                            String.format(RESOURCE_REDIS_KEY, value), key)));
        }
        if (MapUtils.isNotEmpty(payload)) {
            payload = Maps.newHashMap(payload);
            payload.put("locale", internalLocale);
        }
        return Try.ofNullable(getTranslations(keys, resourceKeyValueMap, rootSolnResourceKeyValueMap,
                        internalLanguage, payload))
                .getOrElseGet(ign -> new HashMap<>());
    }

    // private function to validate IETF code
    private boolean isValidIETF(String code) {
        String sanitizedCode = StringUtils.replace(code, "-", "_");
        return Try.of(() -> LocaleUtils
                .isAvailableLocale(LocaleUtils.toLocale(sanitizedCode))).orElse(false);
    }

    // function to validate locale and return to global default('en_US') if invalid and sanitized locale if valid
    private String validIETFOrDefaultLocale(String code) {
        return isValidIETF(code) ? sanitizedIETFCode(code) : DEFAULT_LOCALE;
    }

    // function to validate language and return to global default('en-US') if invalid and the language if valid
    private String validIETFOrDefaultLanguage(String code) {
        return isValidIETF(code) ? code : DEFAULT_LANG;
    }

    private Pair<String, String> getRootSolutionsNonRx(String appName) {
        return Pair.of(appName, SolutionIdCache.getSolutionId(appName, GlobalConstants.PROMETHEUS_OWNER_ID,
                StringUtils.EMPTY, dataspace, eventClient,
                logger, ignoreSolutionIdLookupException).orElse("rootDefault"));
    }

    private Pair<String, String> getRootSolutionsRx(String applicationName) {
        return Pair.of(applicationName, ScheduledRxUtils.tryFromSingle(SolutionIdCache.getSolutionId(applicationName,
                        GlobalConstants.PROMETHEUS_OWNER_ID, StringUtils.EMPTY, dataspace,
                        eventClientRx,
                        logger, ignoreSolutionIdLookupException))
                .onFailure(error -> logger.error("No Root solution found using default value", error))
                .orElse("rootDefault"));
    }

    private Map<String, String> getTranslations(String[] keys, Map<String, String> resourceKeyValueMap,
                                                Map<String, String> rootResourceKeyValueMap,
                                                String language, Map<String, Object> payload) {
        return Arrays.stream(keys)
                .map(key -> translateKeys(resourceKeyValueMap, rootResourceKeyValueMap, language, payload,
                        key))
                .distinct()
                .collect(Collectors.toMap(Pair::getKey, Pair::getValue));
    }

    private Pair<String, String> translateKeys(Map<String, String> resourceKeyValueMap,
                                               Map<String, String> rootResourceKeyValueMap,
                                               String language, Map<String, Object> payload,
                                               String key) {

        String translatedValue;
        if (checkIfKeysHaveRootSolnKeys(List.of(key))) {
            translatedValue = rootResourceKeyValueMap.containsKey(key)
                    ? resolveRedisTranslation(rootResourceKeyValueMap.get(key), key, language)
                    : logWarningReturnKey(key);
        } else {
            translatedValue = resourceKeyValueMap.containsKey(key)
                    ? resolveRedisTranslation(resourceKeyValueMap.get(key), key, language)
                    : logWarningReturnKey(key);
        }
        if (MapUtils.isNotEmpty(payload)) {
            translatedValue = payloadSubstitution(translatedValue, payload);
        }
        return Pair.of(key, translatedValue);
    }

    private String logWarningReturnKey(String key) {
        logger.debug("Resource Key {} not present in the redis table, skipping translation", key);
        return key;
    }

    private String resolveRedisTranslation(String encodedResourceValue, String key, String language) {
        return StringUtils.isEmpty(encodedResourceValue) ? key : getResourceValue(encodedResourceValue, language, key);
    }

    private String getResourceValue(String encodedResourceValue, String language, String key) {
        return findValueV2(getLocalizedValuesV2(encodedResourceValue), key, language);
    }

    private String findValueV2(Data resource, String key, String language) {
        List<LocalizedValueTypeDefinition> valueList = resource.getLocalizedValues();
        return valueList.stream()
                .filter(localizedValueTypeDefinition -> localizedValueTypeDefinition.getLanguage().equals(language))
                .findFirst()
                .map(LocalizedValueTypeDefinition::getValue)
                .orElseGet(() -> handleDefaultLangV2(language, resource.getDefaultLanguage(), key, valueList));
    }

    private String handleDefaultLangV1(String language, String key,
                                       List<LocalizedValueTypeDefinition> valueList) {
        logger.debug("language {} not present in the redis table, skipping translation for key {},"
                + " using default language", language, key);
        return valueList.stream()
                .filter(valueTypeDef -> Objects.nonNull(valueTypeDef.getAdditionalProperties().get("isDefault"))
                        && (Boolean) valueTypeDef.getAdditionalProperties().get("isDefault"))
                .findFirst()
                .map(LocalizedValueTypeDefinition::getValue)
                .orElseGet(() -> handleError(key, language));
    }

    private String handleDefaultLangV2(String language, String defaultLanguage,
                                       String key, List<LocalizedValueTypeDefinition> valueList) {
        logger.debug("language {} not present in the redis table, skipping translation for key {},"
                + " using default language {}", language, key, defaultLanguage);
        return valueList.stream()
                .filter(def -> def.getLanguage().equals(defaultLanguage))
                .findFirst()
                .map(LocalizedValueTypeDefinition::getValue)
                .orElseGet(() -> handleDefaultLangV1(language, key, valueList));
    }

    private Data getLocalizedValuesV2(String encodedResourceValue) {
        return Json.decodeValue(encodedResourceValue, Data.class)
                .onFailure(err -> logger.error("Error while decoding value to LocalizedValueTypeDefinition", err))
                .orElse(new Data());
    }

    private String handleError(String key, String language) {
        logger.warn("Default language value not present in the redis table, skipping translation for key {}",
                language, key);
        return key;
    }


    // TL-48816 null values in payload maps cause the MapValueResolver to fall through to the
    // JavaBeanValueResolver which tries to call setAccessible on PolyglotMap objects resulting
    // in a InaccessibleObjectException. Since we only accept payloads as maps, we have no need
    // to use JavaBeanValueResolver which is installed by default.
    private Try<String> applyTemplate(Handlebars handleBars,String value, Map<String, Object> payload) {
        return Try.of(() -> handleBars.compileInline(value))
                .mapTry(template -> template.apply(Context.newBuilder(payload)
                                .resolver(MapValueResolverWithNullHandling.INSTANCE)
                                .build()))
                .onFailure(err -> logger
                        .error("Warning Payload Substitution failed: ", err));
    }


    private String payloadSubstitution(String value, Map<String, Object> payload) {
        Handlebars handleBars = new Handlebars();
        StringHelpers.register(handleBars);
        handleBars.registerHelpers(ConditionalHelpers.class);
        Map<String,Object> defaultPayload = Maps.newHashMap();
        defaultPayload.putAll(payload);
        defaultPayload.put("locale", DEFAULT_LOCALE);
        return applyTemplate(handleBars,value,payload)
                .recoverWith(throwable -> applyTemplate(handleBars,value,defaultPayload))
                .orElse(value);
    }

    private Map<String, String> getResourceValuesFromRedis(List<String> keys, String solnId) {
        String tableName = String.format(RESOURCE_REDIS_KEY, solnId);
        return new HashMap<>(getValuesFromRedis(keys, tableName, ""));
    }


    private boolean checkIfKeysHaveRootSolnKeys(List<String> keys) {
        return keys.stream().anyMatch(key -> StringUtils.startsWithIgnoreCase(key, APP_KEY_FORMAT_START)
                && StringUtils.endsWithIgnoreCase(key,KEY_FORMAT_END));
    }

    private List<String> getRootKeysKeys(List<String> keys) {
        return keys.stream().filter(key -> StringUtils.startsWithIgnoreCase(key, APP_KEY_FORMAT_START)
                && StringUtils.endsWithIgnoreCase(key,KEY_FORMAT_END)).distinct().collect(Collectors.toList());
    }

    private Map<String, String> getValuesFromRedis(List<String> keys, String tableName, String appName) {
        List<String> convertedKeys;
        convertedKeys = keys.stream().map(key -> extractField(key, appName))
                .filter(StringUtils::isNotBlank)
                .distinct().collect(Collectors.toList());
        return filterResponse(convertedKeys.isEmpty() ? Maps.newHashMap() :
                ScheduledRxUtils.tryFromSingle(redisClient.rxGetMultiHashFieldValue(tableName, convertedKeys))
                        .onFailure(error -> logger
                                .error("Error while retrieving key-values {} from redis hash key {}", keys,
                                        tableName, error))
                        .orElse(Maps.newHashMap()))
                .entrySet().stream()
                .collect(Collectors.toMap(entry -> convertBackToKeys(entry.getKey(),appName), Map.Entry::getValue));
    }


    private String extractField(String key, String appName) {
        return StringUtils.isEmpty(appName) ? Optional.ofNullable(StringUtils
                .substringBetween(key, SOLUTION_KEY_FORMAT_START, KEY_FORMAT_END)).orElse("")
                : Optional.ofNullable(StringUtils
                .substringBetween(key, String.format(APP_KEY_FORMAT, appName), KEY_FORMAT_END)).orElse("");
    }

    private String convertBackToKeys(String key, String appName) {
        return StringUtils.isEmpty(appName) ? Optional.of(
                StringUtils.join(SOLUTION_KEY_FORMAT_START, key, KEY_FORMAT_END)).orElse("")
                : Optional.of(StringUtils.join(String.format(APP_KEY_FORMAT, appName), key, KEY_FORMAT_END))
                .orElse("");
    }

    @JsClass(displayName = "Map")
    public static class TLMap {
    }
}