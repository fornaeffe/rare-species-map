# Rare Species Map

## Project overview

This project generates an interactive map showing areas where rare species are more likely to be observed, using GBIF / iNaturalist Research Grade observations.

The application consists of:

1. A Python geospatial preprocessing pipeline
2. A static SPA frontend
3. Vector tiles containing rarity scores aggregated on H3 cells
4. A reverse proxy to add CORS to the generated data package served from GitHub Releases

---

# Main idea


# Current ecological scoring model

The current model estimates whether a geographic cell contains species that are unusually rare relative to the typical observations of the people who observed there.

The goal is to identify places where observers, on average, observe species rarer than the species they usually observe elsewhere.

This helps reduce observer bias caused by highly skilled or highly prolific naturalists.

---

# Species rarity

Species rarity is computed globally from occupancy.

For each species:

occupancy(species) =
number of distinct H3 cells occupied by the species.

Species rarity is then defined as:

rarity(species) =
1 / sqrt(occupancy + k)

The pipeline currently uses `k = 9` to reduce the influence of species with very low recorded occupancy while preserving their rarity order.

Therefore:
- widespread species receive low rarity
- geographically restricted species receive high rarity


---

# Cell-level observer normalization

For each H3 visualization cell:

1. Observations are grouped by:
   - cell
   - observer
   - species

2. For each observer within a cell:
   - duplicate observations of the same species are ignored
   - the mean rarity of the observed species is computed

This produces:

mean_rarity(cell, observer)

---

# Observer baseline correction

For each observer:

observer_mean_rarity(observer) =
average mean rarity across all cells visited by that observer.

Then, for every cell-observer pair:

residual_rarity =
mean_rarity(cell, observer) - observer_mean_rarity(observer)

Interpretation:
- positive values mean the observer found species rarer than their usual standard
- negative values mean the observer found species more common than their usual standard

---

# Final cell rarity score

For each cell:

rarity_zscore =
mean residual rarity across all observers in that cell.

Interpretation:
- positive scores indicate cells where observers tend to observe species rarer than they normally observe elsewhere
- negative scores indicate cells dominated by comparatively common species

This score is used for map coloration.

---

# Confidence score

A separate confidence score is computed for visualization opacity.

The confidence score increases with:
- number of observations
- diversity of independent observers

Observer diversity is measured using the effective number of observers derived from Shannon entropy.

This prevents:
- single-observer hotspots
- poorly sampled cells
- unstable rarity estimates

Confidence is intentionally separated from rarity:
- rarity determines color
- confidence determines opacity

This allows visually highlighting:
- strong and well-supported hotspots
while fading:
- uncertain or weakly sampled areas.

---

# Important interpretation caveat

The map estimates:

"places where observers detect species rarer than the species they typically observe elsewhere"

The map does NOT directly estimate:
- absolute biodiversity
- conservation priority
- ecological integrity
- true species richness

The model is specifically designed to reduce:
- sampling effort bias
- observer skill bias
- observer specialization bias

while preserving geographically meaningful ecological signals.

# Licenses

All the code inside this repo is released under GPL-3.0 license.

Generated PMTiles and summary JSON files (available in Releases) are under CC BY-NC 4.0 license.

# Data source

- GBIF.org (7 May 2026) GBIF Occurrence Download https://doi.org/10.15468/dl.v2j3ye

## Updating the GBIF data

### Request the download

1. Open the [iNaturalist Research-grade Observations download page](https://www.gbif.org/dataset/50c9509d-22c7-4a22-a47d-8c48425ef4a7/download). Under **GBIF annotated occurrence archive**, click **Continue** and sign in to GBIF.
2. Keep only the dataset filter, with key `50c9509d-22c7-4a22-a47d-8c48425ef4a7`. This matches the May 2026 worldwide download. Leave country, date, and coordinate filters unset. The pipeline filters for usable coordinates, species and observers during preprocessing. [Original GBIF download request](https://api.gbif.org/v1/occurrence/download/0000920-260507073636908)
3. Select **Simple occurrence data** (`SIMPLE_CSV)) and submit the request. When GBIF finishes preparing it, download the ZIP and record the download DOI and citation. The **Source archive** contains publisher data, and the annotated **Darwin Core Archive** uses a different column layout. [GBIF download formats](https://techdocs.gbif.org/en/data-use/download-formats)

### Prepare the input and rebuild

1. Extract the `.csv` from the ZIP. GBIF Simple CSV is tab-separated UTF-8 text with a header. Allow space for the ZIP, the extracted file, and the pipeline's intermediate and temporary files. In May 2026, the ZIP was about 24 GB and the extracted input about 92 GB.
2. Before replacing the old input, check that the new header has the same 50 columns in the same order as `CSV_COLUMNS` in [schemas.py](pipeline/rare_species_map/schemas.py). The reader assigns columns by position. If the header differs, resolve the schema mismatch before running the pipeline. Keep the header and tabs intact and place the extracted file at `data/raw/raw.csv`. You can also keep its original filename and pass its path with `--input`.
3. With [uv](https://docs.astral.sh/uv/) installed, run from the repository root. The command uses the locked dependencies and Python 3.14 or newer. DuckDB installs the community H3 extension on first use if needed.

   ```powershell
   uv run --project pipeline --locked python pipeline/scripts/run_pipeline.py
   ```

   Run all four steps for each new snapshot. The pipeline rebuilds filtered observations, species occupancy and cell scores in `data/processed/`, then writes the five PMTiles files (`rare_species_cells3.pmtiles` through `rare_species_cells7.pmtiles`) and `cell_scores_summary.json` to `web/static/tiles/`.

   Step 2 also refreshes `data/processed/diagnostics/species-occupancy-histogram.png`, including when run on its own. The plot counts species in bins that double in width and shows occupancies 1 through 20 individually. A custom occupancy filename gets its own `<filename>.histogram.png` in the `diagnostics/` directory next to the Parquet.

4. After the run succeeds, check that all six map files were regenerated. From `web/`, run `npm ci` if dependencies are needed, then `npm run dev` and preview the map with **Local Assets**.
5. To update the public map, publish those six files together in a GitHub Release marked **Latest**. The production proxy serves that release. Update the GBIF citation above and deploy the frontend with both map attribution links pointing to the DOI of the published snapshot. [Frontend attribution](web/src/routes/+page.svelte)
