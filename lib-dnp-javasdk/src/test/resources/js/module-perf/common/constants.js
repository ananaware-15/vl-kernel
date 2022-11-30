const APPLICATION_NAME = 'qa-jskerneltest';
const MPF_ERROR_RESPONSE = {
  TRANSIENT_ERROR: 'TRANSIENT_ERROR',
  PERMANENT_ERROR: 'PERMANENT_ERROR',
  PERMANENT_INFRASTRUCTURE_ERROR: 'PERMANENT_INFRASTRUCTURE_ERROR'
};
const MPF_MESSAGE_RESPONSE = {
  END_PROCESSING: 'END_PROCESSING',
  START_PROCESSING: 'START_PROCESSING',
  ACTIVITY_REQUEST: 'ACTIVITY_REQUEST'
};
const OBJECT_TYPE = {
  uiComponent: { name: 'uiComponent', version: 1, appName: 'experience-manager' },
  uiScreen: { name: 'uiScreen', version: 1, appName: 'experience-manager' },
  uiScreenContainsUiComponent: { name: 'uiScreenContainsUiComponent', version: 1, appName: 'experience-manager' }
};
module.exports = {
  APPLICATION_NAME,
  MPF_ERROR_RESPONSE,
  MPF_MESSAGE_RESPONSE,
  OBJECT_TYPE
};
