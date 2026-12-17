# Grid indicators

GeoClimate can compute its indicators on a regular grid. The result is the table `grid_indicators`: one row per cell, with the cell identifiers and the columns of the requested indicators.

## Configuration

The grid is described by the `grid_indicators` section of the configuration file:

```json
{
  "parameters": {
    "grid_indicators": {
      "x_size": 100,
      "y_size": 100,
      "indicators": ["BUILDING_HEIGHT", "LCZ_PRIMARY", "LCZ_LOD_1"]
    }
  }
}
```

| Parameter | Default | Description |
|---|---|---|
| `x_size`, `y_size` | required | Width and height of the cells, in meters |
| `indicators` | required | Names of the indicators to compute (see the list below). Upper and lower case are both accepted |
| `rowCol` | `false` | If `true`, `x_size` and `y_size` are the number of columns and rows of the grid |
| `angle` | `0` | Rotation of the grid in degrees, counter-clockwise |
| `output` | `fgb` | Set it to `asc` to save one ASCII grid file per indicator. This format requires square cells and no rotation |
| `domain` | `domain` of the `output` section | Area covered by the grid: `zone` or `zone_extended` |

## List of indicators

| Name to use in `indicators` | Result |
|---|---|
| [LAND_TYPE_FRACTION](#land_type_fraction) | Fraction of the cell covered by each land type |
| [BUILDING_TYPE_FRACTION](#building_type_fraction) | Share of each building type |
| [BUILDING_HEIGHT](#building_height) | Mean and standard deviation of the building heights |
| [BUILDING_HEIGHT_WEIGHTED](#building_height_weighted) | Same as above, weighted by the building areas |
| [BUILDING_HEIGHT_DISTRIBUTION](#building_height_distribution) | Share of the roof area in each height range |
| [HEIGHT_OF_ROUGHNESS_ELEMENTS](#height_of_roughness_elements) | Geometric mean of the building heights |
| [BUILDING_NUMBER](#building_number) | Density of buildings and of blocks |
| [BUILDING_DIRECTION](#building_direction) | Main direction of the buildings |
| [BUILDING_SURFACE_DENSITY](#building_surface_density) | Facade and roof area divided by the cell area |
| [FREE_EXTERNAL_FACADE_DENSITY](#free_external_facade_density) | Free facade area divided by the cell area |
| [FRONTAL_AREA_INDEX](#frontal_area_index) | Facade area facing each direction, by height range |
| [PROJECTED_FACADE_DENSITY_DIR](#projected_facade_density_dir) | Facade area facing each direction, all heights together |
| [ASPECT_RATIO](#aspect_ratio) | Height-to-width ratio of the streets |
| [STREET_WIDTH](#street_width) | Mean street width |
| [SVF](#svf) | Ground sky view factor |
| [TERRAIN_ROUGHNESS](#terrain_roughness) | Terrain roughness length and class |
| [SEA_LAND_FRACTION](#sea_land_fraction) | Fraction of sea and land |
| [UTRF_AREA_FRACTION](#utrf_area_fraction), [UTRF_FLOOR_AREA_FRACTION](#utrf_floor_area_fraction) | Urban typology of the buildings |
| [LCZ_FRACTION](#lcz_fraction) | Fraction of the cell covered by each LCZ type |
| [LCZ_PRIMARY](#lcz_primary) | Main LCZ type of the cell |
| [LCZ_LOD_n](#lcz_lod_n) | Main LCZ type in larger blocks of cells, with `n` from 1 to 9 |
| [URBAN_SPRAWL_AREAS](#urban_sprawl_areas) | Layer of the continuous urban areas |
| [URBAN_SPRAWL_DISTANCES](#urban_sprawl_distances) | Distance to the edge of the urban areas |
| [URBAN_SPRAWL_COOL_DISTANCES](#urban_sprawl_cool_distances) | Distance to the cool areas located inside the urban areas |

## ID_GRID, ID_COL, ID_ROW

These columns are always in the table.

- `ID_GRID`: identifier of the cell. It starts at 0 in the lower left corner, increases from left to right, then row by row up to the upper right corner
- `ID_COL`: column number, from 1 (left) to the right
- `ID_ROW`: row number, from 1 (bottom) to the top

## LAND_TYPE_FRACTION

The land types are `WATER_PERMANENT`, `WATER_INTERMITTENT`, `BUILDING`, `HIGH_VEGETATION`, `LOW_VEGETATION`, `ROAD`, `RAIL` and `IMPERVIOUS` (impervious areas other than roads and buildings).

When two land types overlap, only one is kept, in this order: permanent water, intermittent water, building, high vegetation, low vegetation, rail, road, impervious. The only exception is the high vegetation, because a tree can cover another land type. This case has its own columns.

**Land type alone**

**Corresponding name in the table**: X_FRACTION (e.g. BUILDING_FRACTION, ROAD_FRACTION)

**Description**: Fraction of the cell covered by the land type X, without high vegetation above it

**Method**: `SUM(X_Area without superimposition) / Cell_Area`

**High vegetation above another land type**

**Corresponding name in the table**: HIGH_VEGETATION_Y_FRACTION (e.g. HIGH_VEGETATION_BUILDING_FRACTION, HIGH_VEGETATION_ROAD_FRACTION)

**Description**: Fraction of the cell where high vegetation covers the land type Y

**Method**: `SUM(High_vegetation_Area superimposing Y) / Cell_Area`

**Area without data**

**Corresponding name in the table**: UNDEFINED_FRACTION

**Description**: Fraction of the cell that is not covered by any land type

**Note**: the total building fraction is BUILDING_FRACTION + HIGH_VEGETATION_BUILDING_FRACTION.

## BUILDING_TYPE_FRACTION

**Corresponding name in the table**: AREA_FRACTION_X and FLOOR_AREA_FRACTION_X

**Description**: Share of the buildings of type `X` in the total building footprint (AREA_FRACTION_X) or in the total floor area (FLOOR_AREA_FRACTION_X) of the cell. The sum of all types is 1. In a cell without building, the value of the `UNDEFINED` type is 1. There are too many [building types](Building-layer.rst) to have a fraction of each one, thus several building types are gathered within a broader type `X`. In the following, the key is the type `X` and the list of values are the building types described [here](Building-layer.rst):

- `undefined`: building, undefined
- `individual_housing`: house, detached, bungalow, farm, villa, terrace, cabin
- `collective_housing`: apartments, barracks, abbey, dormitory, sheltered_housing, workers_dormitory, condominium
- `undefined_residential`: residential
- `commercial`: commercial, internet_cafe, money_transfer, pharmacy, post_office, cinema, arts_centre, brothel, casino, sustenance, hotel, restaurant, bar, cafe, fast_food, ice_cream, pub, aquarium
- `tertiary`: government, townhall, retail, gambling, music_venue, nightclub, shop, store, supermarket, office, terminal, airport_terminal, bank, bureau_de_change, boat_rental, car_rental, research_institute, community_centre, conference_centre, events_venue, exhibition_centre, social_centre, studio, theatre, library, healthcare, entertainment_arts_culture, hospital, information, civic
- `education`: education, swimming-pool, fitness_centre, sports_centre, college, kindergarten, school, university, museum, gallery
- `light_industrial`: industrial, factory, warehouse, port, manufacture
- `heavy_industrial`: refinery
- `non_heated`: silo, barn, cowshed, ruins, church, chapel, military, castle, monument, fortress, synagogue, mosquee, musalla, shrine, cathedral, agricultural, farm_auxiliary, digester, horse_riding, stadium, track, pitch, ice_rink, sports_hall, ammunition, bunker, casemate, shelter, religious, place_of_worship, wayside_shrine, station, stable, sty, greenhouse, kiosk, marketplace, marker, warehouse, planetarium, fire_station, water_tower, grandstand, transportation, toll_booth, hut, shed, garage, service, storage_tank, slurry_tank

**Method**: `SUM(Bu_Area of type X) / SUM(Bu_Area)` and `SUM(Bu_Floor_Area of type X) / SUM(Bu_Floor_Area)`

## BUILDING_HEIGHT_WEIGHTED

Two indicators are calculated: average building height and standard deviation building height.

The first:

**Corresponding name in the table**: AVG_HEIGHT_ROOF_AREA_WEIGHTED

**Description**: Mean building’s roof height within the cell (the building heights being weighted by the building areas)

**Method**: `SUM(Bu_Roof_Height * Bu_Area) / SUM(Bu_Area)`

The second:

**Corresponding name in the table**: STD_HEIGHT_ROOF_AREA_WEIGHTED

**Description**: Variability of the building’s roof height within the cell (the building heights being weighted by the building areas)

**Method**: By default, the indicator of variability is the Standard Deviation (STD) defined as:

→ `SQRT(SUM(Bu_Area * (Bu_Roof_Height - AVG_HEIGHT_ROOF_AREA_WEIGHTED)^2) / SUM(Bu_Area))`

## BUILDING_HEIGHT

Two indicators are calculated: average building height and standard deviation building height.

The first:

**Corresponding name in the table**: AVG_HEIGHT_ROOF

**Description**: Mean building’s roof height within the grid cell

**Method**: `SUM(Bu_Roof_Height) / NB_Building`

The second:

**Corresponding name in the table**: STD_HEIGHT_ROOF

**Description**: Standard deviation building’s roof height within the grid cell

**Method**: `SQRT(SUM((Bu_Roof_Height - AVG_HEIGHT_ROOF)^2) / NB_Building)`

## BUILDING_SURFACE_DENSITY

**Corresponding name in the table**: BUILDING_SURFACE_DENSITY

**Description**: All building facades (free facades and roofs) included in a grid cell divided by the cell area

**Method**: `building_fraction + free_external_facade_density`

## FREE_EXTERNAL_FACADE_DENSITY

**Corresponding name in the table**: FREE_EXTERNAL_FACADE_DENSITY

**Description**: Sum of all building free facades (roofs are excluded) included in a grid cell, divided by the cell area.

**Method**: `(SUM(Bu_TotalFacadeLength * Height_Wall) - SUM(Bu_SharedFacadeLength * MIN(Height_Wall_Bu1, Height_Wall_Bu2))) / Cell_Area`

## SEA_LAND_FRACTION

Two indicators are calculated: the sea and the land fractions.

The first:

**Corresponding name in the table**: LAND_FRACTION

**Description**: Sum all patches of land that are in a grid cell (land coming from the sea_land_mask layer) and divide by the cell area

**Method**: `SUM(Land_Area) / Cell_Area`

The second:

**Corresponding name in the table**: SEA_FRACTION

**Description**: Sum all patches of sea that are in a grid cell (sea coming from the sea_land_mask layer) and divide by the cell area

**Method**: `SUM(Sea_Area) / Cell_Area`

## ASPECT_RATIO

**Corresponding name in the table**: ASPECT_RATIO

**Description**: Aspect ratio such as defined by Stewart et Oke (2012): mean height-to-width ratio of street canyons (LCZs 1-7), building spacing (LCZs 8-10), and tree spacing (LCZs A - G).

**Method**: A simple approach based on the street canyons assumption is used for the calculation. The sum of facade area within a given grid cell area is divided by the area of free surfaces of the given grid cell (not covered by buildings).

→ `0.5 * Cell_free_external_facade_density / (1 - Cell_building_fraction)`

## SVF

**Corresponding name in the table**: SVF

**Description**: Grid cell ground Sky View Factor such as defined by Stewart et Oke (2012): ratio of the amount of sky hemisphere visible from ground level to that of an unobstructed hemisphere. In our case, only buildings are considered as obstructing the atmosphere.

**Method**: The calculation is based on the [ST_SVF](http://www.h2gis.org/docs/dev/ST_SVF/) function of H2GIS using only buildings as obstacles and with the following parameters: ray length = 100, number of directions = 60. Using a uniform grid mesh of 10 m resolution, the SVF obtained has a standard deviation of the estimate of 0.03 when compared with the most accurate method (according to [Bernard et al. (2018)](https://dx.doi.org/10.3390/cli6030060)).

Using a grid of regular points, the density of points used for the calculation actually depends on building density (higher the building density, lower the density of points). To avoid this phenomenon and have the same density of points per free ground surface, we use an H2GIS function to distribute randomly points within free surfaces (ST_GeneratePoints). This density of points is set by default to 0.008, based on the median of [Bernard et al. (2018)](https://dx.doi.org/10.3390/cli6030060) dataset.

**References**:

- Stewart, Ian D., and Tim R. Oke. “[Local climate zones for urban temperature studies](https://journals.ametsoc.org/doi/full/10.1175/BAMS-D-11-00019.1).” Bulletin of the American Meteorological Society 93, no. 12 (2012): 1879-1900.
- Jérémy Bernard, Erwan Bocher, Gwendall Petit, Sylvain Palominos. “[Sky View Factor Calculation in Urban Context: Computational Performance and Accuracy Analysis of Two Open and Free GIS Tools](https://www.mdpi.com/2225-1154/6/3/60).” Climate, MDPI, 2018, Urban Overheating - Progress on Mitigation Science and Engineering Applications, 6 (3), pp.60.

## TERRAIN_ROUGHNESS

Two indicators are calculated: the roughness length and the roughness class.

The first:

**Corresponding name in the table**: EFFECTIVE_TERRAIN_ROUGHNESS_LENGTH

**Description**: Effective terrain roughness length (z0).

**Method**: The method for z0 calculation is based on the Hanna and Britter (2010) procedure (see equation (17) and examples of calculation p. 156 in the corresponding reference). The `cell_frontal_area_index_distribution_Hx_y_Dw_z` is used to calculate the mean projected facade density (considering all directions) and `z0` is then obtained multiplying the resulting value by the `cell_geometric_mean_height`.

**Warning**: With the current method, if a building facade follows the line separating two grid cells, it will be counted for both grid cells (even though this situation is probably almost impossible with a regular rectangular grid).

The second:

**Corresponding name in the table**: EFFECTIVE_TERRAIN_ROUGHNESS_CLASS

**Description**: Effective terrain class from the effective terrain roughness length (z0). The classes are defined according to the Davenport lookup Table (cf Table 5 in Stewart and Oke, 2012)

**Method**: The Davenport definition defines a class for a unique z0 value (instead of a range). Then there is no definition of the z0 range corresponding to a certain class. We have arbitrarily defined the boundary between two classes as the arithmetic average between the z0 values of each class.

**Warning**: The choice for the interval boundaries has been made arbitrarily. A definition of the interval based on a log profile of class = f(z0) could lead to different results (especially for classes 3, 4 and 5).

**References**:

- Stewart, Ian D., and Tim R. Oke. “[Local climate zones for urban temperature studies](https://journals.ametsoc.org/doi/full/10.1175/BAMS-D-11-00019.1).” Bulletin of the American Meteorological Society 93, no. 12 (2012): 1879-1900.
- Hanna, Steven R., and Rex E. Britter. “[Wind flow and vapor cloud dispersion at industrial and urban sites](https://www.wiley.com/en-fr/Wind+Flow+and+Vapor+Cloud+Dispersion+at+Industrial+and+Urban+Sites-p-9780816908639).” Vol. 7. John Wiley & Sons, 2010.

## UTRF_AREA_FRACTION

Several indicators result from this choice. They are identical as the ones described in the [UTRF output table](UTRF-classification.rst).

## UTRF_FLOOR_AREA_FRACTION

Several indicators result from this choice. They are identical as the ones described in the [UTRF output table](UTRF-classification.rst).

## LCZ_FRACTION

**Corresponding name in the table**: LCZ_PRIMARY_X (e.g. LCZ_PRIMARY_2, LCZ_PRIMARY_104)

**Description**: Fraction of the cell covered by each LCZ type. The LCZ are [calculated at the RSU scale](LCZ-classification.rst) and then aggregated to the grid. There is one column for each LCZ type found in the study area.

**Range of values**: [0, 1]

**Method**: `SUM(RSU_Area of LCZ type X) / Cell_Area`

## LCZ_PRIMARY

The main LCZ type of the cell. The columns of [LCZ_FRACTION](#lcz_fraction) are also added, with the following ones:

| Corresponding name in the table | Description |
|---|---|
| `LCZ_PRIMARY` | LCZ type that covers the largest part of the cell. The codes are given in the [LCZ classification page](LCZ-classification.rst) |
| `LCZ_SECONDARY` | Second LCZ type of the cell. It has no meaning when the cell contains only one LCZ type |
| `MIN_DISTANCE` | Fraction of the cell covered by `LCZ_PRIMARY` |
| `LCZ_UNIQUENESS_VALUE` | Between 0 and 1. The higher the value, the more `LCZ_PRIMARY` dominates the second LCZ type |
| `LCZ_EQUALITY_VALUE` | Up to 1. The higher the value, the more evenly the LCZ types share the cell |

**Method**: `LCZ_UNIQUENESS_VALUE = |Area_First_LCZ - Area_Second_LCZ| / (Area_First_LCZ + Area_Second_LCZ)`

The columns are empty when the cell does not intersect any RSU.

## LCZ_LOD_n

This indicator describes the LCZ at a coarser level of detail (LOD). The grid is divided into fixed blocks of 3ⁿ x 3ⁿ cells, starting from the lower left corner.

| Name | Size of a block | With cells of 100 m |
|---|---|---|
| `LCZ_LOD_1` | 3 x 3 cells | 300 m |
| `LCZ_LOD_2` | 9 x 9 cells | 900 m |
| `LCZ_LOD_3` | 27 x 27 cells | 2700 m |

`n` goes from 1 to 9. Each level is computed from the initial grid, so `LCZ_LOD_3` can be requested without `LCZ_LOD_1` and `LCZ_LOD_2`. `LCZ_PRIMARY` is computed automatically.

The LCZ types are divided into two groups:

- urban: LCZ 1 to 10 and 105 (bare rock or paved)
- natural: LCZ 101 to 104, 106 and 107 (vegetation, bare soil and water)

All the cells of a block have the same values:

| Corresponding name in the table | Description |
|---|---|
| `ID_ROW_LOD_n`, `ID_COL_LOD_n` | Row and column of the block |
| `LCZ_PRIMARY_LOD_n` | Most frequent LCZ type in the block. If several types have the same number of cells, the built types are chosen first, from LCZ 1 to LCZ 10, then 105, 107, 106, 101, 102, 103 and 104 |
| `LCZ_URBAN_LOD_n` | Number of urban cells in the block. Empty if there is none |
| `LCZ_NATURAL_LOD_n` | Number of natural cells in the block. Empty if there is none |
| `LCZ_PRIMARY_D_LOD_n` | `LCZ_PRIMARY_LOD_n` of the neighbouring block in the direction `D`: N, NE, E, SE, S, SW, W or NW |
| `LCZ_URBAN_D_LOD_n` | `LCZ_URBAN_LOD_n` of the neighbouring block in the direction `D` |

The directions follow the rows and the columns of the grid. If the grid is rotated with `angle`, they are rotated too.

### Neighbours of a cell

The LCZ types of the 8 adjacent cells of the initial grid are also added. They do not depend on `n` and are added only once.

| Corresponding name in the table | LCZ type of |
|---|---|
| `LCZ_PRIMARY_N` | the adjacent **cell** to the north |
| `LCZ_PRIMARY_N_LOD_1` | the adjacent **block** of 3 x 3 cells to the north |
| `LCZ_PRIMARY_N_LOD_2` | the adjacent **block** of 9 x 9 cells to the north |

The other directions are NE, E, SE, S, SW, W and NW. The value is empty when the neighbour has no LCZ or is outside the grid. For a larger neighbourhood, use the columns `ID_ROW`, `ID_COL` and `LCZ_PRIMARY`.

The columns of the adjacent blocks are also empty when the block itself has no LCZ.

## URBAN_SPRAWL_AREAS

This indicator does not add its own column to the grid. It creates a new output layer called [urban_sprawl_areas](Sprawl-areas.rst), which contains the continuous urban areas.

**Method**: the adjacent cells with an urban LCZ (1 to 10 and 105) are merged. Then:

- the groups of cells that are too small or too narrow are removed, such as an isolated block of 3 x 3 cells
- two groups are joined when the gap between them is not more than two cells wide
- the holes are filled, so a park surrounded by urban cells belongs to the urban area

## URBAN_SPRAWL_DISTANCES

Two indicators are calculated. The layer `urban_sprawl_areas` is also created.

The first:

**Corresponding name in the table**: URBAN_SPRAWL_INDIST

**Description**: Distance in meters from the cells located inside an urban area to its edge. Empty for the other cells

The second:

**Corresponding name in the table**: URBAN_SPRAWL_OUTDIST

**Description**: Distance in meters from the cells located outside the urban areas to the edge of the nearest one. It is only computed inside the bounding box of the urban areas, and is empty elsewhere

**Method**: distance from the cell centroid to the edge of the urban area

## URBAN_SPRAWL_COOL_DISTANCES

The layers `urban_sprawl_areas` and `urban_cool_areas` are also created. A cool area is a group of adjacent cells with a natural LCZ (101 to 104, 106 and 107), located inside an urban area. The groups that are only one cell wide are removed.

**Corresponding name in the table**: URBAN_SPRAWL_COOL_INDIST

**Description**: Distance in meters from the cells located inside an urban area to the edge of the nearest cool area. The column is missing if there is no cool area

**Method**: distance from the cell centroid to the edge of the cool area

## BUILDING_HEIGHT_DISTRIBUTION

**Corresponding name in the table**: ROOF_FRACTION_DISTRIBUTION_Hx_y

**Description**: Share of the roof area of the cell in the height interval [x, y[ meters. The intervals are 5 m high, from 0 to 75 m. The last column, ROOF_FRACTION_DISTRIBUTION_H75, is for 75 m and more. The height is the mean of the wall and roof heights.

**Range of values**: [0, 1]

**Method**: `SUM(Bu_Area_Hx_y) / SUM(Bu_Area)`

## STREET_WIDTH

**Corresponding name in the table**: STREET_WIDTH

**Description**: Average street width needed by models such as TARGET

**Method**: A simple approach based on the street canyons assumption is used for the calculation. The area weighted mean building height is divided by the aspect ratio (defined as the sum of facade area within a given cell area divided by the area of free surfaces of the given cell (not covered by buildings).

→ `Cell_avg_height_roof_area_weighted / Cell_aspect_ratio`

## FRONTAL_AREA_INDEX

**Corresponding name in the table**: FRONTAL_AREA_INDEX_Hx_y_Dw_z (e.g. FRONTAL_AREA_INDEX_H0_5_D0_30)

**Description**: Facade area facing the directions between `w` and `z` degrees, for the part of the facades located between `x` and `y` meters above the ground. There are 12 directions of 30° and 16 height ranges, so this indicator adds 192 columns. The last height range starts at 75 m and has no fixed upper limit: its name depends on the highest building.

**Method**: `SUM(Projected_Facade_Area_Hx_y_Dw_z) / (Cell_Area * (y - x))`. Only free facades are considered.

## PROJECTED_FACADE_DENSITY_DIR

**Corresponding name in the table**: PROJECTED_FACADE_DENSITY_DIR_Dw_z (e.g. PROJECTED_FACADE_DENSITY_DIR_D0_30)

**Description**: Facade area facing the directions between `w` and `z` degrees, all heights together, divided by the cell area. There are 6 directions of 30° in the range [0, 180[°.

**Method**: Each line representing the facades of a building is projected in order to be perpendicular to the median of each angle range of analysis. Only free facades are considered. The projected surfaces are then summed within each direction of analysis. The analysis is only performed within the [0, 180[° range since the projected facade of a building is identical for opposite directions.

**Warning**: This assumption is right when the cells do not split buildings but could slightly overestimate the results otherwise (the projected facade area is actually overestimated in one direction but OK in the opposite direction).

## HEIGHT_OF_ROUGHNESS_ELEMENTS

**Corresponding name in the table**: GEOM_AVG_HEIGHT_ROOF

**Description**: Geometric mean of the building roof heights.

**Method**: `EXP(SUM(LOG(Bu_Roof_Height)) / NB_Building)`

## BUILDING_DIRECTION

Three indicators are calculated.

The first:

**Corresponding name in the table**: MAIN_BUILDING_DIRECTION

**Description**: Main direction of the buildings contained in a cell. The value is the middle of the angle range (e.g. ANG15_0 for [0, 30[°), or `unknown` if there is no building.

**Method**: The building direction distribution is calculated according to the length of the building SMBR sides (width and length). The [0, 180[° angle range is split into 6 angle ranges of 30°. Then the length of each SMBR building side is attributed to one of these ranges according to the side direction. Within each angle range, the total length of SMBR sides are summed and then the mode of the distribution is taken as the main building direction.

The second:

**Corresponding name in the table**: BUILDING_DIRECTION_UNIQUENESS

**Description**: Indicates how unique is the main building direction.

**Range of values**: [0, 1] - the higher the value, the more unique is the main building direction

**Method**: `| Length_First_Dir - Length_Second_Dir | / (Length_Second_Dir + Length_First_Dir)`

The third:

**Corresponding name in the table**: BUILDING_DIRECTION_EQUALITY

**Description**: Indicates how equal is the building direction distribution of the cell (having `nb_direction` = 6 directions of analysis).

**Method**: From the building direction distribution created in the `MAIN_BUILDING_DIRECTION` indicator calculation, an indicator of equality of the distribution is calculated:

→ `Sum(Min(1/nb_direction, length_dir_i/length_all_dir))`

**Range of values**: [`1/nb_direction`, `1`] - the higher the value the most equal is the distribution

## BUILDING_NUMBER

Two indicators are calculated.

The first:

**Corresponding name in the table**: BUILDING_NUMBER_DENSITY

**Description**: Number of buildings per square meter. A building located on several cells is counted in each of them.

**Method**: `Nb_Building / Cell_Area`

The second:

**Corresponding name in the table**: BLOCK_NUMBER_DENSITY

**Description**: Number of building blocks per square meter.

**Method**: `Nb_Block / Cell_Area`

---

**GeoClimate - documentation 2020 - 2025** - [![Creative Commons License](https://i.creativecommons.org/l/by-sa/4.0/88x31.png)](http://creativecommons.org/licenses/by-sa/4.0/)
This work is licensed under a [Creative Commons Attribution-ShareAlike 4.0 International License](http://creativecommons.org/licenses/by-sa/4.0/).