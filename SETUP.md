# Setup: Supabase + Backblaze B2 + Streamlit Cloud (about 30 minutes)

Menu names on these websites change from time to time; look for the closest match.

## 1. Supabase (the data tables)
1. Sign up at supabase.com and click **New project**.
2. Choose the region closest to you (for example Mumbai) and set a **database password
   with letters and digits only**. Save it.
3. When the project is ready, click **Connect** and copy the **Session pooler**
   connection string (not "Direct connection": the direct one may not work from
   Streamlit Cloud). Replace `[YOUR-PASSWORD]` with your password.
4. You do not create tables by hand. The app creates them on first start.

## 2. Backblaze B2 (the records and backups)
1. Sign up at backblaze.com and open **B2 Cloud Storage**.
2. **Create a bucket**: any unique name, **Private**.
3. Open the bucket details and note its **S3 endpoint** (looks like
   `s3.us-west-004.backblazeb2.com`; use it with `https://` in front).
4. **Application Keys -> Add a New Application Key**: restrict it to your bucket,
   allow read and write. Copy the **keyID** and **applicationKey** at once,
   because the key is shown only one time.

## 3. GitHub and Streamlit Community Cloud
1. Create a **private** GitHub repository and upload `app.py`, `requirements.txt`
   and `.gitignore`. Do not upload any password.
2. At share.streamlit.io choose **Create app**, select the repository, branch,
   and main file `app.py`.
3. Under **Advanced settings -> Secrets**, paste the contents of
   `.streamlit/secrets.toml.example` with your real values. Set `base_url` to the
   app address Streamlit gives you (you can edit it after the first deploy).
4. Deploy.

## 4. First login
1. Department **Administration**, user **Administrator**, password `admin123`.
   Change it at once.
2. Administration shows "Backblaze bucket ... ✅" when the connection works.
   Press **Back up now to Backblaze** once to confirm.
3. Add departments, then use Setup to add coordinators, teachers, courses and
   experiments, and Students to import the lists and download the PIN sheet.

## What is stored where
| Where | What |
|---|---|
| Supabase (PostgreSQL) | All live tables: departments, staff, students, courses, experiments, sessions, attendance, audit log |
| Backblaze B2 `records/` | One JSON file per closed session (who was present, when, how), saved automatically when the teacher closes it |
| Backblaze B2 `backups/` | A full backup (zip of CSV files) once a day, plus on demand |

The Supabase free plan has no automatic backups and pauses a project after a week
of inactivity, so the Backblaze backups matter. Check Administration now and then.
To recover, create a fresh empty database and use Administration -> Restore.
