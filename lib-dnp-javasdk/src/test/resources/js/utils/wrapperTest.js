
function testPojoInJavaScript(context) {
    let myPojo = context.policy().verify("x");

    console.log('testPojoInJavaScript index: ' + myPojo.index);
    console.log('testPojoInJavaScript message: ' + myPojo.message);
    console.log('testPojoInJavaScript stuff: ' + myPojo.stuff);

    return {
        index: myPojo.index,
        message: myPojo.message,
        stuff: myPojo.stuff
    };
}

function testListInJavaScript(context) {
    let myPojos = context.policy().verify("x");

    console.log('testListInJavaScript : ' + myPojos);

    myPojos.forEach(pojo => console.log(`${pojo.index} | ${pojo.message} | ${pojo.stuff}`));
    let flatMap = myPojos.flatMap(pojo => [pojo.index, pojo.message, pojo.stuff]);

    return {
        myPojos: myPojos,
        flatMap: flatMap
    };
}
