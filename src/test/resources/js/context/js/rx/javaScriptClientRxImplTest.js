import { v4 as uuidv4 } from 'uuid';

function handleEvent(context, event) {
    if (event.message === 'fail') {
        throw new Error(event.message);
    }

    var data = {
        'message': 'handleEvent-' + event.message + context.log().getLicensePlate(),
        'uuid': uuidv4()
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
};
