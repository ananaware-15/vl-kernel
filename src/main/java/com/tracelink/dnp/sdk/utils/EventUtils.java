package com.tracelink.dnp.sdk.utils;

import com.tracelink.dnp.utils.functional.Try;
import com.tracelink.dnp.api.context.Context;
import com.tracelink.dnp.api.context.EventHeaders;
import com.tracelink.dnp.api.exceptions.HandlerErrorCode;
import com.tracelink.dnp.api.exceptions.HttpCodedException;
import com.tracelink.dnp.pojos.headers.HeaderContextV1;
import com.tracelink.dnp.pojos.headers.externalrequestheaderv1.HeadersExternalRequestHeaderV1;
import com.tracelink.dnp.pojos.headers.externalresponseheaderv1.HeadersExternalResponseHeaderV1;
import com.tracelink.dnp.pojos.headers.internalrequestheaderv1.HeadersInternalRequestHeaderV1;
import com.tracelink.dnp.pojos.headers.internalresponseheaderv1.HeadersInternalResponseHeaderV1;
import io.vertx.core.json.JsonObject;
import org.apache.commons.lang3.StringUtils;

import java.util.Date;
import java.util.Locale;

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
    public HeadersInternalRequestHeaderV1 createHeaderV1(EventHeaders existingHeader, String topic) {
        HeadersInternalRequestHeaderV1 header = new HeadersInternalRequestHeaderV1();

        HeaderContextV1 contextV1 = new HeaderContextV1();
        // TODO Discussion to be done on handling the AUTHZ Token
        contextV1.withAuthzToken("Authz")
                .withEventId(uuid())
                .withOwnerId(existingHeader.ownerId())
                .withPublisher(existingHeader.publisher())
                .withTimestamp(new Date().getTime());

        header.withEventName(topic)
                .withDataspace(existingHeader.dataspace())
                .withContext(contextV1)
                .withLicensePlate(existingHeader.licensePlate())
                .withLocalizationCode(existingHeader.localizationCode())
                .withIsMock(false);

        return header;
    }

    /**
     * Convert external header to internal header
     *
     * @param externalHeader - External header to convert
     * @param localizationCode - localizationCode to set in header
     * @return headers - internal headers
     */
    public HeadersInternalRequestHeaderV1
            convertHeaderExternalToInternalV1(HeadersExternalRequestHeaderV1 externalHeader, String localizationCode) {
        HeadersInternalRequestHeaderV1 header = new HeadersInternalRequestHeaderV1();

        HeaderContextV1 contextV1 = new HeaderContextV1();
        // TODO Discussion to be done on handling the AUTHZ Token
        contextV1.withAuthzToken("Authz")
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
                .withIsMock(false);

        return header;
    }

    /**
     * Convert internal header to external header
     * @param internalHeader    - the internal header to convert
     * @return                  - external header wrapped by Try
     */
    public Try<HeadersExternalRequestHeaderV1>
                convertHeaderInternalToExternalV1(HeadersInternalRequestHeaderV1 internalHeader) {
        HeadersExternalRequestHeaderV1 externalHeader = new HeadersExternalRequestHeaderV1();

        HeaderContextV1 contextV1 =  internalHeader.getContext();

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
            convertHeadersInternalToExternalV1(HeadersInternalResponseHeaderV1 internalHeader) {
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
    public Try<String> getAppName(HeadersInternalRequestHeaderV1 internalHeader) {
        return Try.ofNullable(internalHeader.getContext())
                .map(context -> context.getAppName())
                .filter(StringUtils::isNotEmpty)
                .recover(event -> internalHeader.getEventName().split(":")[0])
                .filter(StringUtils::isNotEmpty)
                .mapException(e -> new HttpCodedException(HandlerErrorCode._404_NOT_FOUND,
                        "Invalid topic, doesn't include appName"));
    }
}
