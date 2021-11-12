import { APPLICATION_NAME } from './constants';
import { split } from 'lodash';
/**
 * Creates schema info from objectType and version
 * @param {Number} schemaVersion - The version to be used for objectType
 * @param {String} objectType - The business object
 * @param {String} [applicationName] - The application name
 * @param {Boolean} [includeVersion] - if true include version in schemaObjectType and schemaId
 */
class SchemaInfo {
  constructor (schemaVersion, objectType, applicationName, includeVersion) {
    this.objectType = objectType;
    if (includeVersion) {
      this.schemaObjectType = `${applicationName || APPLICATION_NAME}:${objectType}:v${schemaVersion}`;
      this.schemaId = this.schemaObjectType + '.json';
    } else {
      this.schemaObjectType = `${applicationName || APPLICATION_NAME}:${objectType}`;
      this.schemaId = this.schemaObjectType;
    }
    this.schemaVersion = schemaVersion;
    this.schemaConnector = '#';
  }

  getApplication () {
    const parts = split(this.schemaObjectType, ':');
    return parts[0];
  }

  /**
   * Get the TLDB object type.
   */
  getObjectType () {
    return this.objectType;
  }

  /**
   * Get the resolved object type.
   */
  getSchemaObjectType () {
    return this.schemaObjectType;
  }

  /**
   * Get the resolved schema ID.
   */
  getSchemaId () {
    return this.schemaId;
  }

  /**
   * Get the schema version.
   */
  getSchemaVersion () {
    return this.schemaVersion;
  }
}

module.exports = {
  SchemaInfo
};
