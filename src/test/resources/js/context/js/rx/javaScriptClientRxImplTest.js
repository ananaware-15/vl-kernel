import { v4 as uuidv4 } from 'uuid';

async function handleEvent(context, event) {
    if (event.message === 'fail') {
        throw new Error(event.message);
    }

    var data = {
        'message': 'handleEvent-' + event.message + context.log().getLicensePlate(),
        'reject': (event.message === 'reject'),
        'uuid': uuidv4()
    };

    try {
        console.log('Sending event...');
        return await context.transport().events().send('foo:foo-bar:v1', data);
    } catch (err) {
        console.log('Failed to send event: ' + err.message);
        throw err;
    }
};
