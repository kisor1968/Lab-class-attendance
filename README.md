# College Lab Attendance

Streamlit app: department -> teacher login -> rotating-QR student attendance.
Data tables live in Supabase (PostgreSQL). Session records and daily backups live in Backblaze B2.

See **SETUP.md** for the step-by-step deployment.

Run locally (optional): copy `.streamlit/secrets.toml.example` to `.streamlit/secrets.toml`,
fill it in, then
    pip install -r requirements.txt
    python -m streamlit run app.py

Key behaviour
- The QR code on the teacher's screen changes every 30 seconds; a scan is accepted for about 60-90 seconds.
- Students enter roll number + personal PIN (5 wrong tries lock that student for 10 minutes).
- Closing a session saves its record to Backblaze. Reports count closed sessions only.
- A backup zip is written to Backblaze once a day (and on demand from Administration).
