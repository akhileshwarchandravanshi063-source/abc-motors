# KPI dashboard

A single HTML page built from the Athena KPI views (database `abc_motors_dev`, workgroup `abc-motors-dev`).

- `index.html` / `dashboard.html`: the dashboard. The data is baked in, so it opens offline.
- `fetch.py`: runs read-only SELECTs on the Athena views and rebuilds the page from `template.html`.
- `slides/`: images of the architecture and headline KPIs for the presentation.

Rebuild after a new load:

```bash
AWS_PROFILE=abc-motors python dashboard/fetch.py
```
