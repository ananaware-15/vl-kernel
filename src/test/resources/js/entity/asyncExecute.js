/**
 * Handle incoming event.
 *
 * @param {*} event - Event data
 */
function handleEvent(event) {
    console.debug('** asyncExecute.js handleEvent: ' + event.message);
    if (event.message === 'fail') {
        throw new Error(event.message);
    }

    var data = {
        'message': 'asyncExec-' + event.message
    };

    console.debug('** asyncExecute.js creating promise');
    return new Promise((resolve, reject) => {
        setTimeout(function() {
            console.debug('** asyncExecute.js timeout complete: ' + event.message);
            if (event.message === 'reject') {
                reject(new Error(event.message));
            } else {
                resolve(data);
            }
        }, 0);
    });
}
