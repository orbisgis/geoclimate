## Changelog for v1.3.0


- Force bbox geometry coordinates to float
- Fix Sonatype publishing
- Improve OSMTools : automatically retry on 429, 502, 503, 504 and network errors, with an increasing delay (configurable via OVERPASS_MAX_ATTEMPTS).
- Grid indicators : add the `angle` parameter (degrees, counter-clockwise) to compute a rotated grid, based on the H2GIS `ST_MakeGrid` rotation. A rotated grid can only be saved in `fgb`
- Grid indicators : `rowCol` is now `false` by default, `x_size` and `y_size` are the cell size in meters (#1131)
- Grid indicators : the TARGET checks (square cells, size in meters) are only applied when TARGET is requested, the `asc` output requires square and not rotated cells
- Grid indicators : the urban sprawl distance and the TARGET resolution use the real cell size of the grid
- Fix the `lcz_lod` range check
- Add the `format` parameter to choose the file format of the output layers : `fgb` (default), `geojson`, `geojson.gz`, `json` or `csv` (#1057)
- Fix grid rotation 
- Grid indicators : add `LCZ_LOD_n` (n between 1 and 9) to the list of indicators, the `lcz_lod` parameter is removed (#973)
- Grid indicators : add the LCZ of the 8 adjacent cells (`LCZ_PRIMARY_N`, `LCZ_PRIMARY_NE`...) with `LCZ_LOD_n`
- Grid indicators : rename the `LCZ_WARM` and `LCZ_COOL` columns to `LCZ_URBAN` and `LCZ_NATURAL`
- Update H2 to 2.6.260, H2GIS to 2.2.7 and OrbisData to 2.1.4

