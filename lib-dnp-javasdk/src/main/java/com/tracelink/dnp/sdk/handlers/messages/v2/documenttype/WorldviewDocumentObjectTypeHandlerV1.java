package com.tracelink.dnp.sdk.handlers.messages.v2.documenttype;

import com.tracelink.dnp.api.context.rx.DnpContextRx;
import com.tracelink.dnp.api.messages.v2.handlers.rx.TLDeciderMessageHandlerRxV2;
import com.tracelink.dnp.api.messages.v2.payload.SingleMessage;
import com.tracelink.dnp.api.messages.v2.response.TLDeciderReturnV2;
import com.tracelink.dnp.pojos.opensearchmanager.documentobjecttypedefinitionv1.OpensearchManagerDocumentObjectTypeDefinitionV1;
import io.reactivex.Single;

public class WorldviewDocumentObjectTypeHandlerV1 implements
        TLDeciderMessageHandlerRxV2<SingleMessage<OpensearchManagerDocumentObjectTypeDefinitionV1>> {
    @Override
    public Single<TLDeciderReturnV2> processMessage(DnpContextRx dnpContextRx,
                                                    SingleMessage<OpensearchManagerDocumentObjectTypeDefinitionV1>
                                                            tlJsonObjectSingleMessage) {
        TLDeciderReturnV2 response = new TLDeciderReturnV2().withActionType(TLDeciderReturnV2.ActionType.SEND_REQUEST);
        dnpContextRx.log().info("WorldviewDocumentObjectTypeHandlerV1 executed - empty implementation");
        return Single.just(response);
    }
}
