# Facebook Custom Audience Automation

![Python 3.12+](https://img.shields.io/badge/Python-3.12+-3776AB?logo=python&logoColor=white)
![Google Cloud Functions](https://img.shields.io/badge/Google_Cloud-Functions-4285F4?logo=googlecloud&logoColor=white)
![BigQuery](https://img.shields.io/badge/BigQuery-Source-669DF6?logo=googlebigquery&logoColor=white)
![Meta Marketing API](https://img.shields.io/badge/Meta-Marketing_API-0467DF?logo=meta&logoColor=white)

Keep Facebook Custom Audiences in sync with customer segments in BigQuery. Runs as a Google Cloud Function, on a schedule or from a Google Sheets menu.

[Quick start](#quick-start) · [Configuration](#configuration) · [Running the sync](#running-the-sync) · [Development](#development) · [Limitations](#limitations)

## Features

- **Full sync:** adds new customers and removes those no longer in BigQuery, so opt-outs reach Facebook.
- **Private by design:** names, emails and phone numbers are SHA-256 hashed before they leave Google Cloud.
- **Hands-off audiences:** creates an audience for each new segment and reuses it on later runs.
- **Fault isolation:** if one segment fails, the others still sync and the failure is reported.
- **Built-in safeguards:** a table with no usable rows never empties an audience.

## How it works

```mermaid
flowchart LR
    S[Cloud Scheduler] --> F
    G[Google Sheets menu] --> F
    B[(BigQuery<br/>one table per segment)] --> F[Cloud Function<br/>normalise and hash]
    F --> M[Facebook<br/>Custom Audiences]
```

On each run, the function:

1. Lists the tables in the dataset, skipping views.
2. Finds the audience that matches each table, or creates one if the table has at least 1,000 rows.
3. Normalises and hashes the customer data. Values that are already hashed are sent unchanged.
4. Uploads users in batches of 10,000, replacing the member list of existing audiences.

> [!IMPORTANT]
> BigQuery is the source of truth. People added to a synced audience by hand are removed on the next run. Do not run the sync while a table is loading, because a partly loaded table shrinks its audience.

## Quick start

### Prerequisites

- A Google Cloud project with billing enabled, and the [gcloud CLI](https://cloud.google.com/sdk/docs/install)
- A Facebook ad account that has accepted the Custom Audience terms
- A Facebook app, and an access token with the `ads_management` permission

### 1. Prepare the data

Create one BigQuery table per segment, all in the same dataset, with these columns:

| Column | Description |
| --- | --- |
| `mailing_address_first_name` | First name |
| `mailing_address_last_name` | Last name |
| `email` | Email address |
| `phone` | Phone number, including the country code |

<details>
<summary><b>Loading data that is already hashed</b></summary>

Normalise values before hashing them with SHA-256, or Facebook cannot match them:

- **Email:** trimmed and lowercase
- **Names:** lowercase, letters only
- **Phone:** digits only, with the country code and no leading zeros

</details>

<details>
<summary><b>How audiences are named</b></summary>

Audience names come from table names, with "O2O" (offline to online) added:

| Table | Audience |
| --- | --- |
| `cat_suv` | `VEHICLE CATEGORY: SUV O2O` |
| `event_test_drive` | `EVENT NAME: TEST DRIVE O2O` |
| `channel_web` | `CHANNEL: WEB O2O` |
| `location_x` | `LOCATION X O2O` |

`cat`, `event` and `channel` are expanded only as whole words. Earlier versions also expanded them inside longer words. The sync renames those audiences in place, so ads that use them keep working.

If two tables map to the same name, neither is synced and both are reported as failed.

</details>

### 2. Store the secrets

In Secret Manager, create `fb-app-secret` and `fb-access-token`. Then give the function's service account these roles:

- BigQuery Data Viewer
- BigQuery Job User
- Secret Manager Secret Accessor

### 3. Deploy

```bash
gcloud functions deploy sync-audiences \
  --gen2 \
  --runtime=python313 \
  --region=<region> \
  --source=. \
  --entry-point=main \
  --trigger-http \
  --no-allow-unauthenticated \
  --timeout=3600s \
  --max-instances=1 \
  --memory=512Mi \
  --set-env-vars=FB_APP_ID=<id>,FB_AD_ACCOUNT_ID=<id>,GCP_PROJECT_ID=<project>,BQ_DATASET_ID=<dataset> \
  --set-secrets=FB_APP_SECRET=fb-app-secret:latest,FB_ACCESS_TOKEN=fb-access-token:latest
```

> [!WARNING]
> Keep the long timeout and the single instance. A run that is cut off can leave an audience incomplete, and overlapping runs can create duplicates.

## Configuration

Settings are read from environment variables. [.env.example](.env.example) lists them all.

| Variable | Required | Description |
| --- | :---: | --- |
| `FB_APP_ID` | Yes | Facebook app ID |
| `FB_APP_SECRET` | Yes | Facebook app secret |
| `FB_ACCESS_TOKEN` | Yes | Access token with `ads_management` |
| `FB_AD_ACCOUNT_ID` | Yes | Ad account ID, with or without `act_` |
| `GCP_PROJECT_ID` | Yes | Google Cloud project ID |
| `BQ_DATASET_ID` | Yes | Dataset that holds the segment tables |
| `MIN_AUDIENCE_SIZE` | No | Minimum rows needed to create an audience. Default: `1000` |

## Running the sync

### On a schedule

Recommended, so that opt-outs reach Facebook without anyone starting the sync.

<details>
<summary><b>Set up Cloud Scheduler</b></summary>

1. Enable the API and create a service account that is allowed to call the function:

   ```bash
   gcloud services enable cloudscheduler.googleapis.com

   gcloud iam service-accounts create audience-sync-scheduler

   gcloud functions add-invoker-policy-binding sync-audiences \
     --region=<region> \
     --member=serviceAccount:audience-sync-scheduler@<project>.iam.gserviceaccount.com
   ```

2. Get the function's URL:

   ```bash
   gcloud functions describe sync-audiences --gen2 --region=<region> --format="value(serviceConfig.uri)"
   ```

3. Create the job. This one runs every day at 03:00 UTC. Choose a time after your tables have finished loading.

   ```bash
   gcloud scheduler jobs create http sync-audiences-daily \
     --location=<region> \
     --schedule="0 3 * * *" \
     --time-zone="Etc/UTC" \
     --uri=<function-url> \
     --http-method=POST \
     --oidc-service-account-email=audience-sync-scheduler@<project>.iam.gserviceaccount.com \
     --oidc-token-audience=<function-url> \
     --attempt-deadline=30m
   ```

4. Test it, then check the function's logs:

   ```bash
   gcloud scheduler jobs run sync-audiences-daily --location=<region>
   ```

Cloud Scheduler waits at most 30 minutes, so it shows a longer sync as failed even if it succeeds. The function's logs have the actual result.

</details>

### From Google Sheets

Adds a **Facebook Audience List > Create Audience** menu to a spreadsheet.

<details>
<summary><b>Set up the menu</b></summary>

1. In the spreadsheet, open **Extensions > Apps Script**.
2. Copy in [Code.gs](apps_script/Code.gs) and [appsscript.json](apps_script/appsscript.json). To see the manifest, turn it on under **Project Settings**.
3. Under **Project Settings > Script Properties**, set `CLOUD_FUNCTION_URL` to the function's URL.
4. Link the script to the same Google Cloud project as the function, and give each user the Cloud Run Invoker role.
5. Reload the spreadsheet and choose the menu item.

If Cloud Run rejects the user's identity token, add the script's OAuth client ID as a [custom audience](https://cloud.google.com/run/docs/configuring/custom-audiences) on the service.

Apps Script stops after 6 minutes. If a sync takes longer, check the function's logs for the result.

</details>

## Development

Requires Python 3.12 or later.

```bash
git clone https://github.com/chigface/Automation-Facebook-Custom-Audience.git
cd Automation-Facebook-Custom-Audience

python -m venv .venv
source .venv/bin/activate  # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt

pytest
ruff check .
```

To run the function locally, set the environment variables and sign in to Google Cloud:

```bash
gcloud auth application-default login
functions-framework --target=main
```

> [!CAUTION]
> Requests to the local function change the real ad account. Use a test dataset and ad account.

### Project structure

```text
├── main.py                     Cloud Function entry point
├── audience_sync/
│   ├── config.py               Environment settings
│   ├── bigquery_source.py      Reads segments and names audiences
│   ├── hashing.py              Normalises and hashes customer data
│   ├── facebook_audiences.py   Marketing API client
│   └── sync.py                 Coordinates each run
├── apps_script/                Google Sheets menu
└── tests/
```

## Limitations

- Facebook can take up to 24 hours to apply changes.
- Deleting or renaming a table leaves its old audience, and its members, in place. Delete it in Ads Manager.
- If a replacement fails partway, the audience may be incomplete until the next successful run.
- Facebook allows 90 minutes per replacement, and an audience must have fewer than 100 million members.

## Background

<<<<<<< HEAD
The Medium article [Efficient Custom Audience Automation: A Python-Based Guide using Cloud Functions and BigQuery for Facebook Ads Manager](https://medium.com/@bonifacechigozie/efficient-custom-audience-automation-a-python-based-guide-using-cloud-functions-and-bigquery-for-5e42c56bc6be) explains the thinking behind this project.
=======
The Medium article *Efficient Custom Audience Automation: A Python-Based Guide using Cloud Functions and BigQuery for Facebook Ads Manager* explains the thinking behind this project.
>>>>>>> e7fb0ebd7c3bf4c57eb2a8b58df4b4d28b5bac66
