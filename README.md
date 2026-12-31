# Facebook Custom Audience Automation

Syncs customer segments from BigQuery to Facebook Custom Audiences. It runs as a Google Cloud Function and can be started from a Google Sheets menu.

## How it works

Each table in a BigQuery dataset is one customer segment. On every run, the function:

1. Lists the tables in the dataset. Views are skipped.
2. Finds the Custom Audience that matches each table name. If there is none and the table has at least 1,000 rows, it creates one.
3. Normalises and SHA-256 hashes the customer data. Values that are already hashed are sent as they are.
4. Uploads the users in batches of 10,000. For an existing audience, the upload replaces the member list.

### Removals

BigQuery is the source of truth. Anyone no longer in a table is removed from its audience on the next run, including people added to the audience by hand. Facebook can take up to 24 hours to apply changes.

To prevent accidental loss, an audience is left unchanged and reported as failed if its table has no usable rows, or if two tables map to the same audience name. Do not run the sync while a table is being loaded, because a partly loaded table shrinks its audience.

If one table fails, the others still sync. The response lists the failed tables, and the logs give the reason.

## Source tables

Every table in the dataset needs these columns:

| Column | Notes |
| --- | --- |
| `mailing_address_first_name` | |
| `mailing_address_last_name` | |
| `email` | |
| `phone` | Must include the country code |

If you hash values before loading them, normalise them first: lowercase and trimmed emails, lowercase names without punctuation, and digits-only phone numbers.

Audience names come from table names. For example, `cat_suv` becomes `VEHICLE CATEGORY: SUV O2O` ("O2O" means offline to online). The words `cat`, `event` and `channel` are expanded only when they stand alone, so `location_x` becomes `LOCATION X O2O`.

Earlier versions also expanded them inside longer words. The sync renames those audiences in place, so ads that use them keep working.

## Configuration

Set these as environment variables. See [.env.example](.env.example).

| Variable | Description |
| --- | --- |
| `FB_APP_ID` | Facebook app ID |
| `FB_APP_SECRET` | Facebook app secret |
| `FB_ACCESS_TOKEN` | Access token with the `ads_management` permission |
| `FB_AD_ACCOUNT_ID` | Ad account ID, with or without `act_` |
| `GCP_PROJECT_ID` | Google Cloud project ID |
| `BQ_DATASET_ID` | Dataset that holds the segment tables |
| `MIN_AUDIENCE_SIZE` | Optional. Minimum rows needed to create an audience, default `1000` |

## Deployment

Store `FB_APP_SECRET` and `FB_ACCESS_TOKEN` in Secret Manager as `fb-app-secret` and `fb-access-token`, then run:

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

The long timeout and single instance matter: a run that is cut off can leave an audience incomplete, and overlapping runs can create duplicates.

The function's service account needs the BigQuery Data Viewer, BigQuery Job User and Secret Manager Secret Accessor roles.

## Google Sheets menu

1. In the spreadsheet, open **Extensions > Apps Script**.
2. Copy in [Code.gs](apps_script/Code.gs) and [appsscript.json](apps_script/appsscript.json). To see the manifest, turn it on under **Project Settings**.
3. Under **Project Settings > Script Properties**, set `CLOUD_FUNCTION_URL` to the function's URL.
4. Link the script to the same Google Cloud project as the function, and give each user the Cloud Run Invoker role.
5. Reload the spreadsheet and choose **Facebook Audience List > Create Audience**.

Apps Script stops after 6 minutes. If a long sync outlasts it, check the function's logs for the result.

The script sends the user's Google identity token. If Cloud Run rejects it, add the script's OAuth client ID as a [custom audience](https://cloud.google.com/run/docs/configuring/custom-audiences) on the service.

## Development

Requires Python 3.12 or later.

```bash
python -m venv .venv
source .venv/bin/activate  # Windows: .venv\Scripts\activate
pip install -r requirements-dev.txt

pytest
ruff check .
```

To run the function locally, set the environment variables, sign in with `gcloud auth application-default login`, and start `functions-framework --target=main`. Requests to it change the real ad account.

## Limitations

- Deleting or renaming a table does not remove its old audience, which keeps its members. Delete it in Ads Manager.
- If a replacement fails partway, the audience may be incomplete until the next successful run.
- Facebook allows 90 minutes per replacement, and an audience must have fewer than 100 million members.

## Further reading

The Medium article "Efficient Custom Audience Automation: A Python-Based Guide using Cloud Functions and BigQuery for Facebook Ads Manager" explains the background to this project.
