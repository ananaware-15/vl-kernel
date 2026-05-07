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
import org.apache.http.client.config.RequestConfig;
import org.apache.http.client.methods.HttpGet;
import org.apache.http.config.SocketConfig;
import org.apache.http.impl.client.HttpClients;
import org.apache.http.impl.conn.PoolingHttpClientConnectionManager;
import org.apache.http.util.EntityUtils;

import java.net.URI;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;

public class AppConfigFeatureFlagClient implements FeatureFlagClient {
    private static final String REQUEST_URI_APPLICATION = "opus";
    private static final String REQUEST_URI_CONFIGURATION = "opus-profile-feature-flag-";
    private static final int DEFAULT_CONNECTION_REQUEST_TIMEOUT_MS = 500;
    private static final int DEFAULT_CONNECT_TIMEOUT_MS = 1_000;
    private static final int DEFAULT_SOCKET_TIMEOUT_MS = 5_000;
    private static final int DEFAULT_MAX_CONNECTIONS = 128;
    private static final int DEFAULT_MAX_CONNECTIONS_PER_ROUTE = DEFAULT_MAX_CONNECTIONS;
    private static final long DEFAULT_SLOW_REQUEST_THRESHOLD_MS = 1_000L;
    private static final String REQUEST_SCHEME;
    private static final String REQUEST_HOST;
    private static final String REQUEST_PATH;
    private static final int REQUEST_PORT;
    private static final RequestConfig DEFAULT_REQUEST_CONFIG = createDefaultRequestConfig();
    private final ContextLogger defaultLogger;
    private final RequestConfig requestConfig;
    private final long slowRequestThresholdMs;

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
        this(createDefaultHttpClient(),
                createDefaultLogger(),
                DEFAULT_REQUEST_CONFIG,
                DEFAULT_SLOW_REQUEST_THRESHOLD_MS);
    }

    AppConfigFeatureFlagClient(HttpClient httpClient,
                               ContextLogger logger,
                               RequestConfig requestConfig,
                               long slowRequestThresholdMs) {
        this.httpClient = httpClient;
        this.defaultLogger = logger;
        this.requestConfig = requestConfig;
        this.slowRequestThresholdMs = slowRequestThresholdMs;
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
        long startTime = System.currentTimeMillis();
        return Try.of(() -> {
            URI requestURI = new URI(REQUEST_SCHEME, null, REQUEST_HOST, REQUEST_PORT, REQUEST_PATH,
                    "flag=" + flagLower, null);
            HttpGet request = new HttpGet(requestURI);
            request.setConfig(requestConfig);
            return httpClient.execute(request, resp -> {
                AppConfigResponse response = null;
                int status = resp.getStatusLine().getStatusCode();
                String entityStr = Try.ofNullable(resp.getEntity())
                        .mapTry(EntityUtils::toString)
                        .orElse(StringUtils.EMPTY);

                long elapsedMs = System.currentTimeMillis() - startTime;
                logRequestTiming(logger, requestURI, flagLower, status, elapsedMs, entityStr);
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
        }).onFailure(ex -> {
            long elapsedMs = System.currentTimeMillis() - startTime;
            logger.warn("AppConfigClient request for flag '%s' failed after %s ms".formatted(flagLower, elapsedMs), ex);
        });
    }

    private void logRequestTiming(ContextLogger logger,
                                  URI requestURI,
                                  String flagLower,
                                  int status,
                                  long elapsedMs,
                                  String entityStr) {
        logger.debug(() -> "AppConfigClient REQ %s : (%d) %s (%d ms)".formatted(
                requestURI, status, entityStr, elapsedMs));
        if (elapsedMs >= slowRequestThresholdMs) {
            logger.warn("AppConfigClient request for flag '{}' exceeded slow request threshold: {} ms, status {}",
                    flagLower, elapsedMs, status);
        }
    }

    private static RequestConfig createDefaultRequestConfig() {
        return RequestConfig.custom()
                .setConnectionRequestTimeout(DEFAULT_CONNECTION_REQUEST_TIMEOUT_MS)
                .setConnectTimeout(DEFAULT_CONNECT_TIMEOUT_MS)
                .setSocketTimeout(DEFAULT_SOCKET_TIMEOUT_MS)
                .build();
    }

    private static HttpClient createDefaultHttpClient() {
        PoolingHttpClientConnectionManager connectionManager = new PoolingHttpClientConnectionManager();
        connectionManager.setMaxTotal(DEFAULT_MAX_CONNECTIONS);
        connectionManager.setDefaultMaxPerRoute(DEFAULT_MAX_CONNECTIONS_PER_ROUTE);
        connectionManager.setDefaultSocketConfig(SocketConfig.custom()
                .setSoTimeout(DEFAULT_REQUEST_CONFIG.getSocketTimeout())
                .build());
        return HttpClients.custom()
                .setConnectionManager(connectionManager)
                .disableAutomaticRetries()
                .setDefaultRequestConfig(DEFAULT_REQUEST_CONFIG)
                .build();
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
