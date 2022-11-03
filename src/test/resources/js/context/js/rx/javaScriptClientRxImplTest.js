import { v4 as uuidv4 } from 'uuid';

async function handleEvent(context, event) {
    console.log(`handleEvent enter [${event.message} : ${event.value}]`);

    if (event.message === 'fail') {
        throw new Error(event.message);
    }

    if (event.message === 'sleep') {
        const sleepTime = event.value || 1000;
        console.log(`Before sleep of ${sleepTime} ms`)
        await new Promise(resolve => setTimeout(resolve, sleepTime));
        console.log(`After sleep of ${sleepTime} ms`)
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
