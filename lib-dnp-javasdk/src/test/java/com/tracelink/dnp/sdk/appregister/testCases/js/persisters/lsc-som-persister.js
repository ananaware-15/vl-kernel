function getObject(context, id, readContext) {
  return JSON.stringify({
    values: [
      {
        id
      }
    ]
  });
}

function putObject(context, payload, writeContext) {
  const parsedPayload = JSON.parse(payload);
  return JSON.stringify({
    entries: [
      {
        id: parsedPayload.id || 'lsc-som-id'
      }
    ]
  });
}

function search(context, userQuery, translationMetadata, filteringCriteria, readContext) {
  return JSON.stringify({
    values: []
  });
}

module.exports = {
  getObject,
  upsertObject,
  search
};
