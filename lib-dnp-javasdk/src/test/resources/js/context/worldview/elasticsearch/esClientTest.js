function testSearchWithTranslate (context, event) {
  const indexType = event.indexType;
  const queryObject = event.queryObject;
  const isLuceneQuery = event.isLuceneQuery;

  const esClient = context.worldview().elasticsearch();
  console.log('Elasticsearch query:', queryObject);

  const translatePromise = isLuceneQuery
    ? esClient.translate(queryObject)
      .then(osJsonObject => {
        console.log('Elasticsearch translated query:', osJsonObject);
        return osJsonObject;
      })
      .catch(error => {
        console.error('Error translating query:', error);
        return Promise.reject(error);
      })
    : Promise.resolve(queryObject);

  return translatePromise
    .then(osJsonObject => esClient.search(indexType, osJsonObject))
    .then(function (res) {
      console.log('Elasticsearch matching documents: ' + res);
      return {
        result: res
      };
    });
}
