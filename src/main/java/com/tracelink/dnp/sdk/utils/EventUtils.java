package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.EventHeaders;
import com.tracelink.dnp.api.exceptions.HandlerErrorCode;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.pojos.headers.HeaderContextV2;
import com.tracelink.dnp.pojos.headers.externalrequestheaderv1.HeadersExternalRequestHeaderV1;
import com.tracelink.dnp.pojos.headers.externalresponseheaderv1.HeadersExternalResponseHeaderV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv2.HeadersInternalRequestHeaderV2;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv2.HeadersInternalResponseHeaderV2;
import io.reactivex.Single;
import io.vertx.core.json.JsonObject;
import org.apache.commons.lang3.StringUtils;

import java.util.Date;
import java.util.Locale;
import java.util.Optional;

import static com.tracelink.dnp.utils.DnpUtils.uuid;

public class EventUtils {

    public EventUtils() {
    }

    /**
     * Function for creating the headers
     * @param topic - existing topic
     * @param existingHeader - existing header to build new header from
     * @return Internal header
     */
    public HeadersInternalRequestHeaderV2 createHeaderV2(EventHeaders existingHeader, String topic) {
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2();
        HeaderContextV2 contextV2 = new HeaderContextV2();
        // TODO Discussion to be done on handling the AUTHZ Token
        contextV2.withAuthzToken("Authz")
                .withEventId(uuid())
                .withOwnerId(existingHeader.ownerId())
                .withPublisher(existingHeader.publisher())
                .withTimestamp(new Date().getTime());

        header.withEventName(topic)
                .withDataspace(existingHeader.dataspace())
                .withContext(contextV2)
                .withLicensePlate(existingHeader.licensePlate())
                .withLocalizationCode(existingHeader.localizationCode())
                .withAdditionalProperty("fromMethod",existingHeader.eventTopic())
                .withIsMock(false);

        return header;
    }

    /**
     * Function for creating the headers
     * @param topic - existing topic
     * @param appName - Name of app to send message
     * @param existingHeader - existing header to build new header from
     * @return Internal header
     */
    public HeadersInternalRequestHeaderV2 createHeaderV2(HeadersInternalRequestHeaderV2 existingHeader,
            String appName, String topic) {
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2();
        HeaderContextV2 contextV2 = new HeaderContextV2();
        // TODO Discussion to be done on handling the AUTHZ Token
        contextV2.withAuthzToken(Optional.ofNullable(existingHeader.getContext().getAuthzToken()).orElse("Authz"))
                .withEventId(uuid())
                .withAppName(appName)
                .withOwnerId(existingHeader.getContext().getOwnerId())
                .withPublisher(existingHeader.getContext().getPublisher())
                .withTimestamp(new Date().getTime());

        header.withEventName(topic)
                .withDataspace(existingHeader.getDataspace())
                .withContext(contextV2)
                .withLicensePlate(existingHeader.getLicensePlate())
                .withLocalizationCode(existingHeader.getLocalizationCode())
                .withAdditionalProperty("fromMethod",existingHeader.getEventName())
                .withIsMock(false);

        return header;
    }

    /**
     * Convert external header to internal header
     *
     * @param externalHeader - External header to convert
     * @param localizationCode - localizationCode to set in header
     * @param authzToken - authorization token to set in header
     * @return headers - internal headers
     */
    public HeadersInternalRequestHeaderV2
            convertHeaderExternalToInternalV1(HeadersExternalRequestHeaderV1 externalHeader, String localizationCode,
                                              String authzToken) {
        HeadersInternalRequestHeaderV2 header = new HeadersInternalRequestHeaderV2();
        HeaderContextV2 contextV1 = new HeaderContextV2();
        // TODO Discussion to be done on handling the AUTHZ Token
        contextV1.withAuthzToken(authzToken)
                .withEventId(uuid())
                .withOwnerId(externalHeader.getOwnerId())
                .withAppName(externalHeader.getAppName())
                .withPublisher(uuid())
                .withTimestamp(new Date().getTime());

        header.withEventName(externalHeader.getEventName())
                .withDataspace(externalHeader.getDataspace())
                .withContext(contextV1)
                .withLicensePlate(uuid())
                .withLocalizationCode(localizationCode)
                .withAdditionalProperty("fromMethod","HttpGateway")
                .withIsMock(false);

        return header;
    }

    /**
     * Convert internal header to external header
     * @param internalHeader    - the internal header to convert
     * @return                  - external header wrapped by Try
     */
    public Single<HeadersExternalRequestHeaderV1>
                convertHeaderInternalToExternalV1(HeadersInternalRequestHeaderV2 internalHeader) {
        HeadersExternalRequestHeaderV1 externalHeader = new HeadersExternalRequestHeaderV1();

        HeaderContextV2 contextV1 =  internalHeader.getContext();

        return getAppName(internalHeader)
                .map(appName -> externalHeader
                        .withAppName(appName)
                        .withCorrelationId(internalHeader.getCorrelationId())
                        .withDataspace(internalHeader.getDataspace())
                        .withEventName(internalHeader.getEventName())
                        .withIsMock(internalHeader.getIsMock())
                        .withOwnerId(contextV1.getOwnerId())
                );
    }


    /**
     * Convert internal header to external header
     *
     * @param internalHeader - Internal header to convert
     * @return headers - external headers
     */
    public HeadersExternalResponseHeaderV1
            convertHeadersInternalToExternalV1(HeadersInternalResponseHeaderV2 internalHeader) {
        HeadersExternalResponseHeaderV1 header = new HeadersExternalResponseHeaderV1();

        header.withEventName(internalHeader.getEventName())
                .withCorrelationId(internalHeader.getCorrelationId())
                .withDataspace(internalHeader.getDataspace())
                .withErrCode(internalHeader.getErrCode())
                .withIsErr(internalHeader.getIsErr())
                .withOwnerId(internalHeader.getOwnerId())
                .withErrMsg(internalHeader.getErrMsg());

        return header;
    }

    /**
     * Create Error response header
     *
     * @param code - Error code
     * @param errorMsg - Error message
     * @return headers - external headers
     */
    public HeadersExternalResponseHeaderV1 createErrorHeaderV1(int code, String errorMsg) {
        HeadersExternalResponseHeaderV1 header = new HeadersExternalResponseHeaderV1();

        header.withEventName("unknown")
                .withCorrelationId("")
                .withErrCode(Integer.toString(code))
                .withIsErr(true)
                .withOwnerId("")
                .withErrMsg(errorMsg);

        return header;
    }

    /**
     * Create Error response header
     *
     * @param code - Error code
     * @param errorMsg - Error message
     * @return headers - external headers
     */
    public JsonObject createErrorHeaderV1Json(int code, String errorMsg) {
        var hdr = createErrorHeaderV1(code, errorMsg);
        return JsonObject.mapFrom(hdr);
    }

    /**
     * get AppName from internal header
     * @param internalHeader    - internal header
     * @return                  - appName wrapped by Try
     */
    public Single<String> getAppName(HeadersInternalRequestHeaderV2 internalHeader) {
        return Single.just(internalHeader.getContext())
                .map(HeaderContextV2::getAppName)
                .onErrorResumeNext(event -> Single.just(internalHeader.getEventName().split(":")[0]))
                .onErrorResumeNext(err -> Single.error(new HttpCodedException(HandlerErrorCode._404_NOT_FOUND,
                        "Invalid topic, doesn't include appName")));
    }
}
