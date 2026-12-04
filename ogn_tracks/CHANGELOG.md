## 0.1.0
- First version: OGN APRS recorder, SQLite storage, track API with CORS, gzip, optional HTTPS, IGC export.

## 0.1.1
- Add build.yaml (base image) so newer Home Assistant versions can build the add-on

## 0.2.0
- Optional Convek soaring forecast: set `convek_key` (free key from convek.dev). The add-on fetches thermal strength, cloudbase and convergence a few times a day (18 requests/day by default, within the free 25) and serves them at `/api/convek` for Glidar.
