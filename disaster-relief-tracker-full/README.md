# AI Disaster Relief Tracker

A Flask + Leaflet web app to manage resources, needs, vehicles, and allocations for disaster relief.

## Running locally

```bash
pip install -r requirements.txt
python app.py
```

Then open http://localhost:5000

## Deploying

- Push this repo to GitHub
- Connect it to Render (or Railway / Fly.io)
- Set environment variables (optional):
  - `DRT_WRITE_KEY` = your secret key to protect write access
