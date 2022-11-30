/**
 * wv-client helper class for creating and parsing TLDB primary keys.
 */
class WvKey {
  constructor () {
    this.schemaConnector = '#';
  }

  /**
   * Get key for ID and Schema ID.
   *
   * @param {String} id
   * @param {String} schemaId
   */
  getKey (id, schemaId) {
    return schemaId + this.schemaConnector + id;
  }

  /**
   * Get ID from primary key.
   *
   * @param {String} primaryKey
   */
  getId (primaryKey) {
    return primaryKey.split(this.schemaConnector)[1];
  }
}

module.exports = {
  WvKey
};
