function handleEvent(ctx, event) {
    ctx.log().debug(`*** Enter handleEvent: ${JSON.stringify(event)}`);

    const data = event.data;
    const arrayMap = data.values.filter((num) => num % 2 == 0).map((num) => num + 100);
    data.documents.forEach(doc => ctx.log().debug(`doc = ${doc.idx} | ${doc.name} | ${doc.id}`));

    return {
        arrayMap: arrayMap,
        arrayStr: arrayMap.join('-'),
        objKeys: Object.keys(data),
        hasOwnId: data.hasOwnProperty('id') ? data.id : '--'
    };
}

module.exports = {
    handleEvent
};
