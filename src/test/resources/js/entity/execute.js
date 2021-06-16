/**
 * Handle incoming event.
 *
 * @param {*} event - Event data
 */
function handleEvent(event) {
    console.debug('** execute.js handleEvent: ' + event.message);
    if (event.message === 'fail') {
        throw new Error(event.message);
    }

    return {
        'message': 'exec-' + event.message
    };
}
