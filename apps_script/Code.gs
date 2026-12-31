/** Name of the script property that holds the Cloud Function URL. */
const URL_PROPERTY = 'CLOUD_FUNCTION_URL';

/** Adds the custom menu when the spreadsheet opens. */
function onOpen() {
  SpreadsheetApp.getUi()
    .createMenu('Facebook Audience List')
    .addItem('Create Audience', 'createAudience')
    .addToUi();
}

/** Calls the Cloud Function and shows its response. */
function createAudience() {
  const ui = SpreadsheetApp.getUi();
  const url = PropertiesService.getScriptProperties().getProperty(URL_PROPERTY);
  if (!url) {
    ui.alert(`Set the ${URL_PROPERTY} script property first.`);
    return;
  }

  const response = UrlFetchApp.fetch(url, {
    method: 'post',
    headers: { Authorization: `Bearer ${ScriptApp.getIdentityToken()}` },
    muteHttpExceptions: true,
  });

  const status = response.getResponseCode();
  if (status === 401 || status === 403) {
    ui.alert('You do not have permission to run the audience sync.');
    return;
  }
  ui.alert(status === 200 ? 'Done' : `Failed (HTTP ${status})`,
    response.getContentText(), ui.ButtonSet.OK);
}
