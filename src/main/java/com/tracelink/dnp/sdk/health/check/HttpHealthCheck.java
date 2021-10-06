package com.tracelink.dnp.sdk.health.check;

import com.google.common.collect.Sets;
import com.tracelink.dnp.api.exceptions.InternalServerErrorException;
import io.vertx.core.Handler;
import io.vertx.core.Promise;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.HttpClientRequest;
import io.vertx.core.http.HttpClientResponse;
import io.vertx.core.http.RequestOptions;
import io.vertx.core.json.Json;
import org.apache.commons.collections4.CollectionUtils;
import org.apache.commons.lang3.ObjectUtils;

import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.UUID;

public class HttpHealthCheck extends HealthCheck<HttpClientResponse> {
    private final HttpClient httpClient;
    private final RequestOptions requestOptions;
    private final Long requestTimeout;
    private final HashSet<Integer> acceptedStatusCodesSet;

    /**
     * @param configs the configurations for this HttpHealthCheck.
     */
    public HttpHealthCheck(HttpHealthCheckConfigs configs) {
        super(configs);
        if (Objects.isNull(configs.requestOptions)) {
            throw new IllegalArgumentException("requestOptions cannot be null");
        }
        this.httpClient = vertx.createHttpClient();
        this.requestOptions = configs.requestOptions;
        this.requestTimeout = ObjectUtils.defaultIfNull(configs.requestTimeout, 2000L);
        this.acceptedStatusCodesSet = CollectionUtils.isEmpty(configs.acceptedStatusCodes)
                                      ? Sets.newHashSet(200)
                                      : Sets.newHashSet(configs.acceptedStatusCodes);
    }

    @Override
    protected Handler<Promise<HttpClientResponse>> getCheckCommand() {
        return promise -> {
            String id = UUID.randomUUID().toString();
            logger.debug("{} sending HTTP request with id : {} to {}", this.name, id, Json.encode(this.requestOptions));
            httpClient.request(requestOptions.setTimeout(requestTimeout))
                    .flatMap(HttpClientRequest::send)
                    .onSuccess(response -> {
                        logger.debug("{} received HTTP response with id : {} that is {}", this.name, id,
                                acceptedStatusCodesSet.contains(response.statusCode()) ? "success" : "failure");
                        if (response != null && acceptedStatusCodesSet.contains(response.statusCode())) {
                            promise.complete(response);
                        } else {
                            promise.fail(new InternalServerErrorException("Error while executing health check"));
                        }
                    }).onFailure(promise::fail);
        };
    }

    public static class HttpHealthCheckConfigs extends HealthCheckConfigs<HttpHealthCheckConfigs> {
        private RequestOptions requestOptions;
        private Long requestTimeout;
        private List<Integer> acceptedStatusCodes;

        public RequestOptions getRequestOptions() {
            return requestOptions;
        }

        public HttpHealthCheckConfigs withRequestOptions(RequestOptions requestOptions) {
            this.requestOptions = requestOptions;
            return this;
        }

        public Long getRequestTimeout() {
            return requestTimeout;
        }

        public HttpHealthCheckConfigs withRequestTimeout(Long requestTimeout) {
            this.requestTimeout = requestTimeout;
            return this;
        }

        public List<Integer> getAcceptedStatusCodes() {
            return acceptedStatusCodes;
        }

        public HttpHealthCheckConfigs withAcceptedStatusCodes(List<Integer> acceptedStatusCodes) {
            this.acceptedStatusCodes = acceptedStatusCodes;
            return this;
        }
    }
}
