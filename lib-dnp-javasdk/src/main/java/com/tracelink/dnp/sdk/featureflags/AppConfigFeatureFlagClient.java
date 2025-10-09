package com.tracelink.dnp.sdk.featureflags;

import com.fasterxml.jackson.annotation.JsonAnyGetter;
import com.fasterxml.jackson.annotation.JsonAnySetter;
import com.fasterxml.jackson.annotation.JsonGetter;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.annotation.JsonSetter;
import com.tracelink.dnp.adminutils.sdk.EnvironmentUtils;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureFlagClient;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.apache.http.client.HttpClient;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.util.EntityUtils;

import java.net.URI;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

public class AppConfigFeatureFlagClient implements FeatureFlagClient {
    private static final String REQUEST_URI_APPLICATION = "opus";
    private static final String REQUEST_URI_CONFIGURATION = "opus-profile-feature-flag-";
    private static final String REQUEST_SCHEME;
    private static final String REQUEST_HOST;
    private static final String REQUEST_PATH;
    private static final int REQUEST_PORT;

    static {
        String host = EnvironmentUtils.getValue("APP_CONFIG_AGENT_HOST", "http://localhost");
        String scheme;
        if (host.contains("://")) {
            String[] parts = host.split("://");
            scheme = parts[0];
            host = parts[1];
        } else {
            scheme = "http";
        }
        REQUEST_SCHEME = scheme;
        REQUEST_HOST = host;
        REQUEST_PORT = EnvironmentUtils.getValue("APP_CONFIG_AGENT_PORT", 2772);
        String env = EnvironmentUtils.getNamespace();
        REQUEST_PATH = String.format("/applications/%s/environments/%s/configurations/%s",
                REQUEST_URI_APPLICATION, env, REQUEST_URI_CONFIGURATION + env);
    }

    private final HttpClient httpClient;

    AppConfigFeatureFlagClient() {
        this(HttpClients.createDefault());
    }

    AppConfigFeatureFlagClient(HttpClient httpClient) {
        this.httpClient = httpClient;
    }

    @Override
    public Single<Boolean> checkRx(String flag, boolean defaultValue, DnpContextRx context) {
        return Single.fromCallable(() -> checkKey(flag, defaultValue, context.log()));
    }

    @Override
    public boolean check(String flag, boolean defaultValue, DnpContextRx context) {
        return checkKey(flag, defaultValue, context.log());
    }

    @Override
    public boolean check(String flag, boolean defaultValue, DnpContext context) {
        return checkKey(flag, defaultValue, context.log());
    }

    @Override
    public Single<Boolean> isExistRx(DnpContextRx context, String flag) {
        return Single.fromCallable(() -> isExist(context, flag));
    }

    @Override
    public boolean isExist(DnpContextRx context, String flag) {
        return requestFlag(flag, context.log()).filter(Objects::nonNull).isSuccess();
    }

    private boolean checkKey(String flag, boolean defaultValue, ContextLogger logger) {
        return requestFlag(flag, logger)
                .map(resp -> Optional.ofNullable(resp)
                        .orElse(new AppConfigResponse(defaultValue)))
                .map(AppConfigResponse::isEnabled)
                .getOrElseGet(ex -> defaultValue);
    }

    private Try<AppConfigResponse> requestFlag(String flag, ContextLogger logger) {
        return Try.of(() -> {
            URI requestURI = new URI(REQUEST_SCHEME, null, REQUEST_HOST, REQUEST_PORT, REQUEST_PATH,
                    "flag=" + flag.toLowerCase(), null);
            HttpGet request = new HttpGet(requestURI);
            return httpClient.execute(request, resp -> {
                AppConfigResponse response = null;
                int status = resp.getStatusLine().getStatusCode();
                String entityStr = Try.ofNullable(resp.getEntity())
                        .mapTry(EntityUtils::toString)
                        .orElse(StringUtils.EMPTY);

                logger.debug(() -> String.format("AppConfigFeatureFlagClient REQ %s : (%d) %s",
                        requestURI, status, entityStr));
                if (status == 200) {
                    response = Json.decodeValue(entityStr, AppConfigResponse.class).getOrElseGet(ex -> {
                        logger.warn("AppConfigFeatureFlagClient failed to decode response [" + entityStr + "]", ex);
                        return null;
                    });
                } else if (status > 400) {
                    logger.warn("AppConfigFeatureFlagClient failed to request flag from AppConfig Agent [{} '{}']",
                            status, entityStr);
                }
                return response;
            });
        });
    }

    @SuppressWarnings({"unused", "FieldMayBeFinal"})
    static class AppConfigResponse {
        private boolean enabled;

        public AppConfigResponse(@JsonProperty(value = "enabled", required = true) boolean enabled) {
            this.enabled = enabled;
        }

        @JsonIgnore
        private Map<String, Object> additionalProperties = new HashMap<>();

        @JsonGetter
        public boolean isEnabled() {
            return enabled;
        }

        @JsonSetter
        public void setEnabled(boolean enabled) {
            this.enabled = enabled;
        }

        public AppConfigResponse withEnabled(boolean enabled) {
            this.enabled = enabled;
            return this;
        }

        @JsonAnyGetter
        public Map<String, Object> getAdditionalProperties() {
            return this.additionalProperties;
        }

        @JsonAnySetter
        public void setAdditionalProperty(String name, Object value) {
            this.additionalProperties.put(name, value);
        }
    }
}
