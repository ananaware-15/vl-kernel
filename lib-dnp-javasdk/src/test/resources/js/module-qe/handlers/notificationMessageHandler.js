/**
 * Handle message.
 *
 * @param {*} context - DNP context
 * @param (*) mpfContext - MPF context
 * @param {*} tlObject - Incoming message
 */
function handleMessage(context, mpfContext, tlObject) {
    console.log('***** MpfContext: ' + mpfContext);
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
        var messageType = mpfContext.inputMessageType();
        response = {
                "startProcessingMessages": [
                    {
                        "type": "START_PROCESSING",
                        "messageService": "app-name:fact-service:v1",
                        "messageType": messageType,
                        "payload": {
                            "message": "notification-payload"
                        }
                    }
                ],
                "facts": [
                    {
                        "messageType": messageType,
                        "payload": {
                              "message": "notification-payload"
                         }
                    }
                ]
             };
    }

    console.log('***** ABOUT TO RETURN FROM JS: ' + JSON.stringify(response));
    return response;
}
