/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
async function handleEvent(context, event) {
    const s3 = context.worldview().s3();

    switch (event.type) {
        case 'doesObjectExist':
            return await doesObjectExist(s3, event);

        case 'putObject':
            return await putObject(s3, event);

        case 'putString':
            return await putString(s3, event);

        default:
            throw new Error('Invalid event type: ' + event.type);
    }
}

async function doesObjectExist(s3, event) {
    let result = await s3.doesObjectExist(event.s3Type, event.key);
    console.log('doesObjectExist: ' + result);
    return {
        'result': result
    };
}

async function putObject(s3, event) {
    let result = await s3.putObject(event.s3Type, event.key, event.data);
    return {
        'result': JSON.stringify(result),
        'versionId': result.versionId
    };
}

async function putString(s3, event) {
    let result = await s3.putString(event.s3Type, event.key, event.data);
    return {
        'result': JSON.stringify(result),
        'versionId': result.versionId
    };
}
