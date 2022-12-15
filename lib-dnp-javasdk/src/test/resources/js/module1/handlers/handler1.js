/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function handleEvent(context, event) {
    console.log('***** Handling event on topic: ' + context.headers().event().eventTopic());
    console.log('***** Hello from handleEvent: ' + event);

    var response;

    if(event.message === "giveMeBadResult") {
        response = {
                  'sureThing': 'Here is your bad result',
              };
    } else {
        response = {
                    'message': 'Hi from JS',
                };
    }

    return new Promise((resolve, reject) => {
        setTimeout(() => resolve(response), 100);
    }).then(response=>response);

}

function preRegister(context) {
    context.log().info('***** Pre-Registering handler1 log with context log ')
    console.log('***** Pre-Registering handler1 with console');
}