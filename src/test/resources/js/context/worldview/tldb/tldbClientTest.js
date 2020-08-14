/**
 * Handle incoming event.
 *
 * @param {*} context - DNP context
 * @param {*} event - Event data
 */
function handleEvent(context, event) {
    console.log('Hello from handleEvent: ' + event.message);
    const readContext = context.worldview().tldb().createReadContext();
    readContext.setKeyOnly(false);

    return context.worldview().tldb().getOne(event.message, readContext)
        .then(function (result) {
            console.log('TLDB Result: ' + result);
            return {
                'data': result
            };
        })
        .catch(function (err) {
            console.log('Got error: ' + err.name + ' : ' + err.message);
            throw err;
        });
}