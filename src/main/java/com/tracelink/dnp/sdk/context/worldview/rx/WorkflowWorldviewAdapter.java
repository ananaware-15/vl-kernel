package com.tracelink.dnp.sdk.context.worldview.rx;

import com.tracelink.dnp.pojos.common.conditionv1.CommonConditionV1;
import io.reactivex.Single;

public interface WorkflowWorldviewAdapter {
    Single<String> readWorkflowObject(String objectIdentifier);

    String getWrittenPayload(CommonConditionV1 condition);
}
