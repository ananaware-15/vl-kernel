/**
 * Handle incoming event.
 *
 * @param {*} event - Event data
 */
function handleEvent(event) {
    if (event.message === 'fail') {
        throw new Error(event.message);
    }

    var data = {
        'message': 'asyncExec-' + event.message
    };

    return new Promise((resolve, reject) => {
        setTimeout(function() {
            if (event.message === 'reject') {
                reject(new Error(event.message));
            } else {
                resolve(data);
            }
        }, 0);
    });
}
