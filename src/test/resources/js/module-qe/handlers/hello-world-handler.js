import { Worker } from '/common/Worker'

/**
 * Handle event "qe:hello-request:v1".
 *
 * @param {*} context - DNP context
 * @param {*} event   - Incoming event
 */
function handleEvent(context, event) {
    const id = Math.floor((Math.random() * 100) + 1);

    console.log('Handler1 "' + event.message + '" : ' + id)
    const work = new Worker(id);
    work.beginWork()
    const result = work.endWork()

    const response = {
        'message': `Handler1 '${event.message}' ${id} ${result}`
    }

    return response;
}

module.exports = {
    handleEvent: handleEvent
}