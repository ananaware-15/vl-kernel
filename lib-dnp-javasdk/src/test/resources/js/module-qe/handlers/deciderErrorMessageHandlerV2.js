/**
 * Handle message.
 *
 * @param {*} context - DNP context
 * @param {*} singleMessage - Incoming message
 */
function handleMessage(context, singleMessage) {
    console.log('***** SingleMessage.getPayload(): ' + JSON.stringify(singleMessage.getPayload()));
    console.log('***** SingleMessage..getPayloadWrapper().getMessageError(): ' + JSON.stringify(singleMessage.getPayloadWrapper().getMessageError()));
    const messageError = singleMessage.getPayloadWrapper().getMessageError();
    if ('{}' === JSON.stringify(messageError)) {
        throw new Error("Deserialized messageError is empty")
    }

    const payload = {
        "full": messageError,
        "errorCode": messageError.errorCode,
        "errorMessage": messageError.errorMessage,
        "errorArg": messageError.errorArgs.key1
    };

    const response = {
        "requestList": [{
            "messageService": "app-name:decider-service:v1",
            "messageType": singleMessage.getPayloadWrapper().getMessageType(),
            "payload": payload
        }],
        "factList": [],
        "actionType": "SEND_REQUEST"
    };

    console.log('***** ABOUT TO RETURN FROM JS: ' + JSON.stringify(response));
    return response;
}

/**
 * Determine whether to use the default error retry or not.
 *
 * @param {*} context - DNP context
 * @param {*} singleMessage - Error message to handle
 */
function useDefaultRetry(context, errorMessage) {
    console.log('***** In js custom error handler useDefaultRetry');
    console.log('***** errorMessage payloadWrapper hasCaller(): '+ errorMessage.getPayloadWrapper().hasCaller())
    return errorMessage.getPayloadWrapper().hasCaller();
}

/**
 * preProcessing error message
 *
 * @param {*} context - DNP context
 * @param {*} singleMessage - Error message to handle
 */
function preProcessErrorMessage(context, errorMessage) {
    console.log('***** In js custom error handler preProcessErrorMessage()');
    console.log('***** Not returning anything.')
}

/**
 * create a special name for the timer in default error retry
 *
 * @param {*} singleMessage - Error message to handle
 */
function createTimerName(errorMessage) {
    let timerName = "timerName_" + errorMessage.getPayloadWrapper().getMessageType();
    timerName = timerName.replaceAll(":", "_");
    console.log('***** In js custom error handler createTimerName()');
    console.log('***** timerName is: ' + timerName)
    return timerName;
}

/**
 * Determine whether to use the default error retry or not.
 *
 * @param {*} singleMessage - Error message to handle
 * @param {*} currentRetryCount - current count of the message being retried
 * @param {*} parkBackOffInSeconds - retry configuration parkBackOffInSeconds
 */
function calculateWaitIntervalSecs(errorMessage, currentRetryCount, parkBackOffInSeconds) {
    console.log('***** In js custom error handler calculateWaitIntervalSecs()');
    return currentRetryCount + parkBackOffInSeconds;
}

/**
 * Provides the calculation for the retry timer wait interval in seconds that increases based on the fibonacci series.
 *
 * @param {*} singleMessage - Error message to handle
 * @param {*} currentRetryCount - current count of the message being retried
 * @param {*} parkBackOffInSeconds - retry configuration parkBackOffInSeconds
 */
function calculateFibWaitIntervalSecs(errorMessage, currentRetryCount, parkBackOffInSeconds) {
    console.log('***** In js custom error handler calculateWaitIntervalSecs()');
    a = 0;
    b = 1;
    c = 0;
    for (i =0; i < currentRetryCount; i++) {
        c = a + b;
        a = b;
        b = c;
    }
    return parkBackOffInSeconds * a;
}

module.exports = {
  handleMessage,
  useDefaultRetry,
  preProcessErrorMessage,
  createTimerName,
  calculateWaitIntervalSecs,
  calculateFibWaitIntervalSecs
};