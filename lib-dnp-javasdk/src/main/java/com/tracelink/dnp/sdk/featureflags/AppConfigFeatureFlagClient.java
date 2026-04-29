package com.tracelink.dnp.sdk.featureflags;

import com.fasterxml.jackson.annotation.JsonGetter;
import com.fasterxml.jackson.annotation.JsonSetter;
import com.tracelink.dnp.adminutils.sdk.EnvironmentUtils;
import com.tracelink.dnp.api.context.DnpContext;
import com.tracelink.dnp.api.context.logging.ContextLogger;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.featureflags.FeatureFlagClient;
import com.tracelink.dnp.sdk.logging.DnpLoggerFactory;
import com.tracelink.dnp.sdk.utils.GlobalConstants;
import com.tracelink.dnp.utils.exceptions.DecodeException;
import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.utils.parser.Json;
import io.reactivex.Single;
import org.apache.commons.lang3.StringUtils;
import org.apache.commons.lang3.Strings;
import org.apache.http.client.HttpClient;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.util.EntityUtils;

import java.net.URI;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;

public class AppConfigFeatureFlagClient implements FeatureFlagClient {
    private static final String REQUEST_URI_APPLICATION = "opus";
    private static final String REQUEST_URI_CONFIGURATION = "opus-profile-feature-flag-";
    private static final String REQUEST_SCHEME;
    private static final String REQUEST_HOST;
    private static final String REQUEST_PATH;
    private static final int REQUEST_PORT;
    private final ContextLogger defaultLogger;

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
        this(HttpClients.createDefault(), createDefaultLogger());
    }

    AppConfigFeatureFlagClient(HttpClient httpClient, ContextLogger logger) {
        this.httpClient = httpClient;
        this.defaultLogger = logger;
    }

    @Override
    public Single<Boolean> checkRx(String flag, boolean defaultValue) {
        return Single.fromCallable(() -> checkKey(flag, defaultValue, defaultLogger));
    }

    @Override
    public Single<Boolean> checkRx(String flag, boolean defaultValue, DnpContextRx context) {
        return Single.fromCallable(() -> checkKey(flag, defaultValue, context.log()));
    }

    @Override
    public boolean check(String flag, boolean defaultValue) {
        return checkKey(flag, defaultValue, defaultLogger);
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
    public Single<Boolean> isExistRx(String flag) {
        return Single.fromCallable(() -> isExist(flag));
    }

    @Override
    public Single<Boolean> isExistRx(DnpContextRx context, String flag) {
        return Single.fromCallable(() -> isExist(context, flag));
    }

    @Override
    public boolean isExist(String flag) {
        return requestFlag(flag, defaultLogger).filter(Objects::nonNull).isSuccess();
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
        String flagLower = flag.toLowerCase();
        return Try.of(() -> {
            URI requestURI = new URI(REQUEST_SCHEME, null, REQUEST_HOST, REQUEST_PORT, REQUEST_PATH,
                    "flag=" + flagLower, null);
            HttpGet request = new HttpGet(requestURI);
            return httpClient.execute(request, resp -> {
                AppConfigResponse response = null;
                int status = resp.getStatusLine().getStatusCode();
                String entityStr = Try.ofNullable(resp.getEntity())
                        .mapTry(EntityUtils::toString)
                        .orElse(StringUtils.EMPTY);

                logger.debug(() -> "AppConfigClient REQ %s : (%d) %s".formatted(requestURI, status, entityStr));
                if (status == 200) {
                    response = Json.decodeValueRelaxed(entityStr, AppConfigResponse.class)
                            .filter(cfgResp -> Objects.nonNull(cfgResp.isEnabled()))
                            .getOrElseGet(ex -> {
                                if (ex instanceof NoSuchElementException) {
                                    ex = new DecodeException("Missing required 'enabled' field", ex);
                                }
                                logger.warn("AppConfigClient request for flag '%s' failed to decode response [%s]"
                                        .formatted(flagLower, entityStr), ex);
                                return null;
                            });
                } else if (status >= 400 && !Strings.CS.contains(entityStr, "NoSuchFlag")) {
                    logger.warn("AppConfigClient failed to request flag '{}' from AppConfig Agent: ({}) '{}'",
                            flagLower, status, entityStr);
                }
                return response;
            });
        });
    }

    private static ContextLogger createDefaultLogger() {
        return DnpLoggerFactory.builder()
                .withDataspace(GlobalConstants.STARTUP_DATASPACE)
                .withEventName("AWSAppConfigurationClient")
                .withApplication(AppConfigFeatureFlagClient.class.getSimpleName())
                .withOwnerId(GlobalConstants.PROMETHEUS_OWNER_ID)
                .withContextualOwner(GlobalConstants.PROMETHEUS_OWNER_ID)
                .withTopicName("AWSAppConfigurationClient")
                .withLicensePlate(GlobalConstants.INITIAL_LP)
                .createLogger(AppConfigFeatureFlagClient.class);
    }

    @SuppressWarnings({"unused"})
    static class AppConfigResponse {
        private Boolean enabled;

        public AppConfigResponse() {
        }

        public AppConfigResponse(Boolean enabled) {
            this.enabled = enabled;
        }

        @JsonGetter
        public Boolean isEnabled() {
            return enabled;
        }

        @JsonSetter
        public void setEnabled(Boolean enabled) {
            this.enabled = enabled;
        }

        public AppConfigResponse withEnabled(Boolean enabled) {
            this.enabled = enabled;
            return this;
        }
    }
}
