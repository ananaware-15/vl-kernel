/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
async function handleEvent(context, event) {
    const client = context.transport().messages();

    switch (event.type) {
        case 'publishFact':
            return await publishFact(client, event);

        case 'startMessageProcessing':
            return await startMessageProcessing(client, event);

        case 'sendRequest':
            return await sendRequest(client, event);

        case 'getMpfVersion':
            return await getMpfVersion(client);

        default:
            throw new Error('Invalid event type: ' + event.type);
    }
}

async function publishFact(client, event) {
    var success;
    var error;

    try {
        if (event.messageOptions)
            await client.publishFact(event.messageType, event.payload, event.messageOptions);
        else
            await client.publishFact(event.messageType, event.payload);
        success = true;
    } catch (ex) {
        success = false;
        error = {
            name: ex.name,
            message: ex.message,
            stack: ex.stack
        };
    }

    return {
        type: 'publishFact',
        success: success,
        error: error
    };
}

async function startMessageProcessing(client, event) {
    var success;
    var error;

    try {
        await client.startMessageProcessing(event.messageType, event.payload, event.messageService);
        success = true;
    } catch (ex) {
        success = false;
        error = {
            name: ex.name,
            message: ex.message,
            stack: ex.stack
        };
    }

    return {
        type: 'startMessageProcessing',
        success: success,
        error: error
    };
}

async function sendRequest(client, event) {
    var success;
    var error;

    try {
        if (event.messageOptions)
            await client.sendRequest(event.messageType, event.messageService, event.payload, event.messageOptions);
        else
            await client.sendRequest(event.messageType, event.messageService, event.payload);
        success = true;
    } catch (ex) {
        success = false;
        error = {
            name: ex.name,
            message: ex.message,
            stack: ex.stack
        };
    }

    return {
        type: 'sendRequest',
        success: success,
        error: error
    };
}

async function getMpfVersion(client) {
    let success;
    let error;
    let version;
    try {
        version = await client.getMpfVersion();
        success = true;
    } catch (ex) {
        success = false;
        error = {
            name: ex.name,
            message: ex.message,
            stack: ex.stack
        };
    }

    return {
        type: 'getMpfVersion',
        success: success,
        error: error,
        version: version
    }
}
