import { Worker } from '../common/Worker'

/**
 * Handle event "qe:hello-request2:v1".
 *
 * @param {*} context - DNP context
 * @param {*} event   - Incoming event
 */
function handleEvent(context, event) {
    const id = Math.floor((Math.random() * 100) + 1);

    console.log('Handler2 "' + event.message + '" : ' + id)
    const work = new Worker(id);
    work.beginWork()
    const result = work.endWork()

    var response;
    if (event.message === 'giveMeBadResult') {
        response = {
            'sureThing': 'Here is your bad result'
        }
    } else {
        response = {
            'message': `Handler2 '${event.message}' ${id} ${result}`
        }
    }

    return response;
}

function preDestroy(context) {
     console.log('***** Pre-Destroy handler2');
     console.log('Transport Instance = ' + context.transport());
}

module.exports = {
    handleEvent: handleEvent,
    preDestroy: preDestroy
}