
function arrayTestMapForEach(context, event) {
    var array = event.array;
    console.log('Performing: arrayTest : ' + array);

    array = array.map(x => x * 2);
    array.forEach((data, idx) => context.log().info('Array forEach: {}={}', idx, data));

    return {
        data: array
    };
}
