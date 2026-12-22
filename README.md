# University Databricks Overview

This repository contains **Databricks University Alliance** teaching assets: demo notebooks, sample datasets, and a beginner-friendly ETL sample project you can run in a Databricks workspace.

## Start here

- **University Alliance demo notebooks**: `src/uva_university_alliance/`
  - Instructions: `src/uva_university_alliance/instructions_read_me.md`
- **Sample datasets (World Cup CSVs + `zip_code.csv`)**: `data/`
  - Notes: `data/README.md`
- **Public dataset ETL sample (NOAA weather ingestion)**: `sample_project_noaa_weather_ingestion/`
  - Project readme: `sample_project_noaa_weather_ingestion/noaa_weather_ingestion_read_me.md`
  - Want a faster start? See [Fast start: load the ZIP code table from `data/zip_code.csv`](#fast-start-load-the-zip-code-table-from-datazip_codecsv) below.

## Fast start: load the ZIP code table from `data/zip_code.csv`

The NOAA sample needs a bronze `zip_code` reference table before it can ingest forecasts. By default, `02_zip_code.py` builds it by calling the public Zippopotam.us API once per ZIP code with a 5-second pause between calls, so a full US backfill takes days.

`data/zip_code.csv` is a pre-built export of that table (about 43,600 US ZIP codes). Its columns match the `zip_code` table DDL in `01_set_up_work.py` (`post_code, country, country_abbreviation, latitude, longitude, place_name, state, state_abbreviation, audit_update_ts`). Load it instead of calling the API and the table is ready in seconds.

1. **Configure and set up.** Update `00_variables.py` (catalog and schemas), then run `01_set_up_work.py` to create the schemas.
   - Optional: run `spark.sql(zip_code_ddl)` in `01_set_up_work.py` first if you want the table created with its `post_code` primary key. Otherwise the load in step 3 creates the table for you.
2. **Upload the CSV to a Unity Catalog volume.**
   - Create a volume in your bronze schema, for example `CREATE VOLUME IF NOT EXISTS <catalog>.<bronze_schema>.raw_data`.
   - In Catalog Explorer, open the volume and choose **Upload to this volume**, then upload `data/zip_code.csv`. Or copy it from the repo in a notebook: `dbutils.fs.cp("file:/Workspace/<path-to-repo>/data/zip_code.csv", "/Volumes/<catalog>/<bronze_schema>/raw_data/zip_code.csv")`.
3. **Load the table from the volume.** In `02_zip_code.py`, run the `%run` cells, then run the cell marked **"For a faster process"**:
   - Set `volume_path` to your file, e.g. `/Volumes/<catalog>/<bronze_schema>/raw_data/zip_code.csv`.
   - Set `target_table = zip_code_table_name` (the line is commented out in the notebook).
   - The cell reads the CSV, left-pads `post_code` back to 5 digits (CSV readers drop leading zeros, so `00210` would otherwise become `210`), and appends the rows to the table.
   - To reload into a table that already has rows, use the **"Overwrite zip_code table from volume"** cell at the bottom of the notebook instead (update its volume path first). It runs `INSERT OVERWRITE`, which keeps the table's metadata and constraints and avoids duplicate rows.
4. **Skip the API backfill.** Do not run the `load_zip_codes(start_zip, end_zip)` cell. Use it only to refresh specific ZIP ranges from Zippopotam.us.
5. **Check the load**, e.g. `SELECT count(*), count(DISTINCT post_code) FROM <catalog>.<bronze_schema>.zip_code`. Both counts should be about 43,600 and equal. Then continue with `03_weather_ingest.py`.

## Repository layout

- **`src/`**: notebooks, demos, and teaching materials
  - `src/uva_university_alliance/`
    - `01_set_up.ipynb`, `02_load_data.ipynb`, `03_relationships.ipynb`
    - `dashboard_queries.sql`
    - `04_demo_aibi_dashboard.lvdash.json` (Lakeview dashboard asset)
    - `University_Presentation .pdf` (presentation deck)
- **`data/`**: CSV datasets used by the notebooks (World Cup-related tables), plus `zip_code.csv` for a fast load of the NOAA sample's bronze `zip_code` table
- **`sample_project_noaa_weather_ingestion/`**: Databricks ETL sample that ingests public NOAA/NWS forecast data into Delta tables
  - Notebooks/scripts: `00_variables.py`, `01_set_up_work.py`, `utils_file.py`, `02_zip_code.py`, `03_weather_ingest.py`
- **`.cursor/` / `.vscode/`**: editor configuration for working on this repo
- **`LICENSE`**: repository license
