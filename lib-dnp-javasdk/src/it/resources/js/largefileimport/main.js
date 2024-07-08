
function handleEvent(ctx) {
    const start = Date.now();
    const fileData = require('./data.json');
    ctx.log(`Loaded data from file, took ${Date.now() - start}`);
    return {};
}

module.exports = {
    handleEvent
}
