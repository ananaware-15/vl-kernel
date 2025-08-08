/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
async function handleEvent(context, event) {
    switch (event.test) {
        case 'dispatch':
            return await testDispatch(context, event);
        default:
            throw new Error('Unsupported test: ' + event.test);
    }
}

async function testDispatch(context, event) {
    const payload = {
        id: 12345,
        valid: true,
        message: 'All the foo'
    };

    return context.transport().memos().dispatch(event.topic, payload)
        .then(() => {
            return payload;
        });
}
