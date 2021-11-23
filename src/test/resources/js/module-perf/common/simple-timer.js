import { randomString } from './utilities';

const baseCacheKey = 'metric-timer';

class SimpleTimer {
  constructor (context) {
    this.context = context;
    this.cache = new Map();
  }

  startTimer (name) {
    const cacheKey = this._genCacheKey(name);
    const timeStamp = new Date().getTime();
    // Put start time (in millis) into cache
    this._setToCache(cacheKey, timeStamp);
    return cacheKey;
  }

  endTimer (cacheKey) {
    try {
      // Get name from cache key
      const name = this._getNameFromCacheKey(cacheKey);
      // Get start time from cache
      const dtStart = this._getFromCache(cacheKey);
      // Remove start time from cache
      this._removeFromCache(cacheKey);
      const elapsed = this._elapsedTime(dtStart, new Date().getTime());
      this.context.log().debug(`Timer "${name}" elapsed time: ${elapsed} millis.`);
    } catch (error) {
      this.context.log().warn(`Unable to record metric.timer for cache key "${cacheKey}", reason: ${error}`);
    }
  }

  _elapsedTime (start, end) {
    return end - start;
  }

  _getNameFromCacheKey (cacheKey) {
    const temp = cacheKey.replace(`${baseCacheKey}:`, '');
    const index = temp.lastIndexOf(':');
    return temp.substring(0, index);
  }

  _genCacheKey (name) {
    const str = randomString(20, true);
    return `${baseCacheKey}:${name}:${str}`;
  }

  _getFromCache (cacheKey) {
    return this.cache.get(cacheKey);
  }

  _setToCache (cacheKey, value) {
    this.cache.set(cacheKey, value);
  }

  _removeFromCache (cacheKey) {
    this.cache.delete(cacheKey);
  }
}

module.exports = {
  SimpleTimer
};
