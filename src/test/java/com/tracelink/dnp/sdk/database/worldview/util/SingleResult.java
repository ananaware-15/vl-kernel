/*
 * Copyright (c) 2019 TraceLink, Inc All Rights Reserved
 * User: nyang
 * Date: 2019-04-16
 */

package com.tracelink.dnp.sdk.database.worldview.util;

import com.tracelink.dnp.api.database.result.Result;

public class SingleResult<T extends Result> {
    enum OperationStatus { NOT_DONE, COMPLETED, TIME_OUT }

    OperationStatus operationStatus = OperationStatus.NOT_DONE;
    boolean succeeded = false;
    T worldviewResult;
    String err;

    public OperationStatus getOperationStatus() {
        return operationStatus;
    }

    public boolean isSucceeded() {
        return succeeded;
    }

    public T getWorldviewResult() {
        return worldviewResult;
    }
}


