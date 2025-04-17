package com.tracelink.dnp.sdk.handlers.messages.v2.documenttype;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.context.worldview.tldb.S3TypeEnum;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLDeciderMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.pojos.opensearchmanager.documentobjecttypedefinitionv1.Data;
import com.tracelink.dnp.pojos.opensearchmanager.documentobjecttypedefinitionv1.OpensearchManagerDocumentObjectTypeDefinitionV1;
import com.tracelink.dnp.sdk.context.worldview.WorldviewDocumentObjectProcessor;
import io.reactivex.Single;

/**
 * Handles messages for Worldview document object type definition
 */
public class WorldviewDocumentObjectTypeHandlerV1 implements
        TLDeciderMessageHandlerRxV2<SingleMessage<OpensearchManagerDocumentObjectTypeDefinitionV1>> {

    /**
     * To trigger the document object type flow
     *
     * @param dnpContextRx              dnpContextRx
     * @param tlJsonObjectSingleMessage the incoming message
     * @return a Single of TLDeciderReturnV2
     */
    @Override
    public Single<TLDeciderReturnV2> processMessage(
            DnpContextRx dnpContextRx,
            SingleMessage<OpensearchManagerDocumentObjectTypeDefinitionV1> tlJsonObjectSingleMessage) {

        return Single.defer(() -> {
            dnpContextRx.log().info("WorldviewDocumentObjectTypeHandlerV1 execution started");

            WorldviewDocumentObjectProcessor worldviewDocumentObjectProcessor =
                    new WorldviewDocumentObjectProcessor(dnpContextRx);

            Data data = tlJsonObjectSingleMessage.getPayload().getData();
            S3TypeEnum s3Type = S3TypeEnum.valueOf(data.getS3BucketType());
            String s3DocumentKeyRelative = data.getS3DocumentKeyRelative();
            String s3ModeledObjectKeyRelative = data.getS3ModeledObjectKeyRelative();
            String s3ModeledObjectETag = data.getS3ModeledObjectETag();

            // what should be the response from decider?
            TLDeciderReturnV2 response = new TLDeciderReturnV2()
                    .withActionType(TLDeciderReturnV2.ActionType.DECIDER_RESPONSE);

            return worldviewDocumentObjectProcessor.process(s3Type, s3DocumentKeyRelative,
                            s3ModeledObjectKeyRelative, s3ModeledObjectETag)
                    .doOnComplete(() -> dnpContextRx.log().info("WorldviewDocumentObjectTypeHandlerV1 "
                            + "execution completed"))
                    .doOnError(throwable -> dnpContextRx.log().error("WorldviewDocumentObjectTypeHandlerV1 "
                            + "Error", throwable))
                    .andThen(Single.just(response));
        });
    }
}
