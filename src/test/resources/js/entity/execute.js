/**
 * Handle incoming event.
 *
 * @param {*} event - Event data
 */
function handleEvent(event) {
    if (event.message === 'fail') {
        throw new Error(event.message);
    }

    return {
        'message': 'exec-' + event.message
    };
}
