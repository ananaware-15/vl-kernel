package com.tracelink.dnp.sdk.handlers.messages.v2.messageflow;

import com.tracelink.dnp.adminutils.workflow.TransactionProcessStatus;
import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.s3.S3Options;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.exceptions.NonRetryableException;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLDeciderMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.api.models.TLJsonObject;
import com.tracelink.dnp.sdk.context.rx.DnpContextRxImpl;
import com.tracelink.wv.utils.common.util.json.JsonAttributes;
import io.reactivex.Single;

import static com.tracelink.dnp.sdk.utils.GlobalConstants.WAS_TRANSACTION_IN_ERROR_STATE;

public class TWRErrorRoutingHandler implements TLDeciderMessageHandlerRxV2<SingleMessage<TLJsonObject>> {

    /**
     * @param dnpContextRx context
     * @param message mpfMessage
     * @return tlDeciderReturnV2
     */
    @Override
    public Single<TLDeciderReturnV2> processMessage(DnpContextRx dnpContextRx,
                                                    SingleMessage<TLJsonObject> message) {
        dnpContextRx.log().info("TWRErrorRoutingHandler called.");
        return sendErrorDeciderRequest(dnpContextRx, message);
    }

    private Single<TLDeciderReturnV2> sendErrorDeciderRequest(
            DnpContextRx dnpContextRx, SingleMessage<TLJsonObject> message) {
        dnpContextRx.log().info("transactionProcessingId inside sendErrorDeciderRequest is "
                + message.getPayloadWrapper().getTransactionObjectId());
        return dnpContextRx.worldview().s3().getModeledObject(
                        S3TypeEnum.STATIC, message.getPayloadWrapper().getTransactionObjectId(),
                        S3Options.builder().withEnableOptimisticLocking(true).build())
                .toSingle() //When empty response it throws the error
                .flatMap(transactionObject -> {
                    dnpContextRx.log().info("getModuled object data is " + transactionObject);
                    boolean wasTransactionInErrorState = Boolean.parseBoolean(
                            transactionObject.getString(WAS_TRANSACTION_IN_ERROR_STATE));
                    String status = transactionObject.getJsonObject(JsonAttributes.TRANSACTION_DETAILS)
                            .getString(JsonAttributes.PROCESS_STATUS);
                    if (wasTransactionInErrorState
                            || !status.equals(TransactionProcessStatus.ERROR.value())) {
                        return Single.error(new NonRetryableException("ProcessStatus is not set to the ERROR."));
                    }
                    return new TransactionWorkflowRuntimeMainHandlerV1()
                            .withRedisClient(((DnpContextRxImpl) dnpContextRx).getRedisClient())
                            .sendErrorDeciderRequest(dnpContextRx, transactionObject);
                })
                .onErrorResumeNext(err -> {
                    dnpContextRx.log().error("error message inside sendErrorDeciderRequest " + err.getMessage());
                    return Single.error(err);
                });
    }
}
