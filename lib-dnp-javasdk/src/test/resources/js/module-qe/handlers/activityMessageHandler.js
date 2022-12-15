/**
 * Handle message.
 *
 * @param {*} context - DNP context
 * @param (*) mpfContext - MPF context
 * @param {*} tlObject - Incoming message
 */
function handleMessage(context, mpfContextJs, tlObject) {
    console.log('***** MpfContext: ' + mpfContextJs);
    console.log('***** TlObject: ' + tlObject);

    var response;

    if(tlObject.name === "giveMeBadResult") {
        response = {
                "errorResponse" : {
                    "type": "TRANSIENT_ERROR",
                    "errorCode": 400,
                    "errorInfo": "Here is your bad result"
                }
              };
    } else {
        var messageType = mpfContextJs.inputMessageType();
        response = {
                "messageType": messageType,
                "responsePayload": {
                     "message": "activity-payload"
                }
             };
    }

    console.log('***** ABOUT TO RETURN FROM JS: ' + JSON.stringify(response));
    return response;
}

function doNothing() {
}

module.exports = {
    handleMessage: handleMessage,
    doNothing: doNothing
}
