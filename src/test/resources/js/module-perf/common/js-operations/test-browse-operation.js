import { BaseOperation } from './base-operation';
import { chain, flatMap, get, isEmpty, has, map, reduce, some, upperFirst } from 'lodash';
import { isUndefinedOrNull, isUndefinedOrEmpty, tryStringifyJSON } from '../utilities';
import { JSONPath } from 'jsonpath-plus';
import { SchemaInfo } from '../schema-info';
import { OBJECT_TYPE } from '../constants';
import { SimpleTimer } from '../simple-timer';
const uiScreens = require('../mock-data/uiScreens.json');
const uiComponents = require('../mock-data/uiComponents.json');
const uiScreenContainsUiComponents = require('../mock-data/uiScreenContainsUiComponents.json');
function timerKey (event, object, name) {
  return `${event}:${object}:${name}`;
}

async function queryAll () {
  const response = {
    documents: map(uiScreenContainsUiComponents, o => {
      return {
        payload: JSON.stringify(o)
      };
    })
  };
  return response;
}

async function getMany () {
  const data = [...uiScreens, ...uiComponents];
  const response = {
    documents: map(data, o => {
      return {
        payload: JSON.stringify(o)
      };
    })
  };
  return response;
}

class TestBrowseOperation extends BaseOperation {
  constructor (context, event) {
    super(context, event);
    this.timer = new SimpleTimer(context);
    this.schemaInfo = new SchemaInfo(
      OBJECT_TYPE.uiScreenContainsUiComponent.version,
      OBJECT_TYPE.uiScreenContainsUiComponent.name,
      OBJECT_TYPE.uiScreenContainsUiComponent.appName
    );
    this.columnDefs = [
      { label: 'Id', path: '$.id' },
      { label: 'UiScreen', path: '$.data.name', from: OBJECT_TYPE.uiScreen },
      { label: 'UiComponent', path: '$.data.name', to: OBJECT_TYPE.uiComponent },
      { label: 'Layout', path: '$.data.layout.componentPosition[0]' },
      { label: 'Actions' }
    ];
  }

  async execute () {
    const self = this;
    const totalTimeKey = this.timer.startTimer(timerKey('browse', this.schemaInfo.getObjectType(), 'total'));
    const screenBar = {
      displayName: upperFirst(this.schemaInfo.getObjectType()),
      operations: [{
        displayOrder: 1,
        name: 'Create',
        icon: 'mdiPlus',
        route: 'create?objectType=' + this.schemaInfo.getObjectType()
      }]
    };

    const contentBrowserObject = {
      screenBar: screenBar,
      objectTable: {
        columnDefs: this.columnDefs.map(o => ({ label: o.label }))
      }
    };

    // Fetch all (up to maximumResults) for this objectType
    const queryTimeKey = this.timer.startTimer(timerKey('browse', this.schemaInfo.getObjectType(), 'query'));
    const response = await queryAll(this.schemaInfo.getSchemaId(), this.schemaInfo.getSchemaObjectType());
    this.timer.endTimer(queryTimeKey);

    // If nothing is returned from query, just return empty table
    if (!response || isUndefinedOrEmpty(response.documents)) {
      self.context.log().warn(`Browse ${this.schemaInfo.getObjectType()} query returned no results.`);
      contentBrowserObject.objectTable.data = [];
    } else {
      // If columnDefs includes 'from/to' fields then assume the following:
      // - intent is to gather the foreign objects to render additional information
      // - the json paths refer to the foreign object structure not this object
      self.context.log().debug(`Browse ${this.schemaInfo.getObjectType()} query returned ${response.documents.length} results.`);
      if (some(self.columnDefs, o => has(o, 'from') || has(o, 'to'))) {
        contentBrowserObject.objectTable.data = await self._convertForeignDocuments(response.documents, self.schemaInfo.getObjectType());
      } else {
        contentBrowserObject.objectTable.data = self._convertDocuments(response.documents, self.schemaInfo.getObjectType());
      }
    }

    this.timer.endTimer(totalTimeKey);

    return {
      result: JSON.stringify(contentBrowserObject)
    };
  }

  async _convertForeignDocuments (documents, objectType) {
    this.context.log().debug(`Browse ${objectType} augmenting results with from/to object values".`);

    const fromColumnDef = chain(this.columnDefs)
      .filter(o => has(o, 'from'))
      .head()
      .value();
    const toColumnDef = chain(this.columnDefs)
      .filter(o => has(o, 'to'))
      .head()
      .value();

    // Get supplied ObjectType constant form columnDef
    const fromObjectType = fromColumnDef ? fromColumnDef.from : undefined;
    const toObjectType = toColumnDef ? toColumnDef.to : undefined;
    // Get ObjectType names for pretty logging
    const fromObjectTypeName = get(fromObjectType, 'name', '-');
    const toObjectTypeName = get(toObjectType, 'name', '-');
    // Create SchemaInfos for the foreign object types
    const fromSchemaInfo = fromObjectType ? new SchemaInfo(fromObjectType.version, fromObjectType.name, fromObjectType.appName) : undefined;
    const toSchemaInfo = toObjectType ? new SchemaInfo(toObjectType.version, toObjectType.name, fromObjectType.appName) : undefined;

    // Parse the original response of relationship documents
    const relationships = chain(documents)
      // eslint-disable-next-line array-callback-return, no-empty
      .map(o => { try { return JSON.parse(o.payload); } catch {} })
      .filter(o => !isUndefinedOrNull(o))
      .value();

    // Create the list of foreign keys to fetch
    const foreignKeys = flatMap(relationships, o => {
      const keys = [];
      if (fromSchemaInfo) {
        keys.push(this.wvKey.getKey(o.data.fromId, fromSchemaInfo.getSchemaId()));
      }
      if (toSchemaInfo) {
        keys.push(this.wvKey.getKey(o.data.toId, toSchemaInfo.getSchemaId()));
      }
      return keys;
    });

    // Fetch all foreign objects given list of keys
    let fromAndToResponse;
    if (foreignKeys && !isEmpty(foreignKeys)) {
      const batchReadTimeKey = this.timer.startTimer(timerKey('browse', this.schemaInfo.getObjectType(), 'batchread'));
      this.context.log().debug(`Browse ${objectType} fetching from: ${fromObjectTypeName}, to: ${toObjectTypeName}, keys: ${tryStringifyJSON(foreignKeys)}.`);
      fromAndToResponse = await getMany(foreignKeys);
      this.timer.endTimer(batchReadTimeKey);
      this.context.log().debug(`Browse ${objectType} successfully fetched from: ${fromObjectTypeName}, to: ${toObjectTypeName}, count: ${fromAndToResponse.documents.length}.`);
    }

    const javascriptTimeKey = this.timer.startTimer(timerKey('browse', this.schemaInfo.getObjectType(), 'javascript'));
    let fromAndToObjects;
    if (fromAndToResponse && !isEmpty(fromAndToResponse.documents)) {
      // Re-map the response to have id, and "name", which is the value at path provided in columnDef
      fromAndToObjects = reduce(fromAndToResponse.documents, (acc, value) => {
        const payload = JSON.parse(value.payload);
        const id = this._execJSONPath('$.id', payload);
        // Get path by schemaId
        let path;
        let key;
        if (fromSchemaInfo && payload.schemaId === fromSchemaInfo.getSchemaId()) {
          key = `${fromSchemaInfo.getObjectType()}::${id}`;
          path = fromColumnDef.path;
        }
        if (toSchemaInfo && payload.schemaId === toSchemaInfo.getSchemaId()) {
          key = `${toSchemaInfo.getObjectType()}::${id}`;
          path = toColumnDef.path;
        }
        acc[key] = this._execJSONPath(path, payload);
        return acc;
      }, {});
    }

    // Generate the rows and columns for the table
    // [ { 1: {text: ""}, 2: {text: ""}, 3: {text: ""}, 4: [actions] } ]
    const response = map(relationships, o => {
      const attributes = {};
      // Actions are handled separately
      const columnDefsWithoutAction = this.columnDefs.filter(o => o.path);
      for (let i = 0; i < columnDefsWithoutAction.length; i++) {
        const index = i + 1;
        const columnDef = columnDefsWithoutAction[i];
        if (has(columnDef, 'from')) {
          const key = `${fromSchemaInfo.getObjectType()}::${o.data.fromId}`;
          const from = fromAndToObjects[key];
          attributes[index.toString()] = { text: from || o.data.fromId };
        } else if (has(columnDef, 'to')) {
          const key = `${toSchemaInfo.getObjectType()}::${o.data.toId}`;
          const to = fromAndToObjects[key];
          attributes[index.toString()] = { text: to || o.data.toId };
        } else {
          const text = this._execJSONPath(columnDef.path, o);
          attributes[index.toString()] = { text: text };
        }
      }

      // Add list of actions
      const actionIndex = columnDefsWithoutAction.length + 1;
      const id = this._execJSONPath('$.id', o);
      attributes[actionIndex.toString()] = this._getActions(id, objectType);

      return attributes;
    });

    this.timer.endTimer(javascriptTimeKey);
    return response;
  }

  _convertDocuments (documents, objectType) {
    const docs = [];
    for (let i = 0; i < documents.length; i++) {
      const attr = this._getAttributes(JSON.parse(documents[i].payload), objectType);
      docs.push(attr);
    }

    return docs;
  }

  _getAttributes (payload, objectType) {
    const attributes = {};

    // List of columns to display, in order, retrieved using Json Path notation
    const displayPaths = this.columnDefs.filter(o => o.path).map(o => o.path);
    for (let i = 0; i < displayPaths.length; i++) {
      const index = i + 1;
      const text = this._execJSONPath(displayPaths[i], payload);
      attributes[index.toString()] = { text: text };
    }

    // Add list of actions
    const actionIndex = displayPaths.length + 1;
    attributes[actionIndex.toString()] = this._getActions(this._execJSONPath('$.id', payload), objectType);

    return attributes;
  }

  _execJSONPath (path, payload) {
    try {
      return JSONPath({ path: path, json: payload, flatten: true }).toString();
    } catch (error) {
      this.context.log().error('Failed to find JSON Path of ' + path + ': ', error);
      return '';
    }
  }

  _getActions (id, objectType) {
    return [{
      link: 'View Details',
      route: 'viewdetails?objectType=' + objectType + '&id=' + id
    }, {
      link: 'Edit',
      route: 'update?objectType=' + objectType + '&id=' + id
    }, {
      link: 'Delete',
      route: 'delete?objectType=' + objectType + '&id=' + id
    }];
  }
}

module.exports = {
  TestBrowseOperation
};
