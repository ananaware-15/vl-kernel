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
        case 'addListener':
            return await testAddListener(context, event);
        case 'removeListener':
            return await testRemoveListener(context, event);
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
        .then((count) => {
            payload.count = count;
            return payload;
        });
}

async function testAddListener(context, event) {
    let listener = {};
    switch (event.subTest) {
        case 'success':
            listener.handleMemo = async function (ctx, payload) {
                const exists = await ctx.worldview().s3().doesObjectExist('DYNAMIC', 'foo.bar');
                ctx.log().warn(`Received: ${JSON.stringify(payload)} exists: ${exists}`);
                return {};
            };
            break;
        case 'invalidListenerFunc':
            listener.someFunc = function (ctx, payload) {
                return {};
            };
            break;
        case 'invalidListenerValue':
            listener.handleMemo = '12345';
            break;
    }

    const listenerId = await context.transport().memos().addListener(event.topic, listener);
    return {
        listenerId: listenerId
    };
}

async function testRemoveListener(context, event) {
}
