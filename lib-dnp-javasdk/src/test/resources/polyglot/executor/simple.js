function handleEvent(ctx, event) {
    ctx.log().debug(`*** Enter handleEvent: ${JSON.stringify(event)}`);

    return {
        id: event.id,
        idx: event.idx,
        name: event.name
    };
}

module.exports = {
    handleEvent
};
