/**
 * GeoClimate is a geospatial processing toolbox for environmental and climate studies
 * <a href="https://github.com/orbisgis/geoclimate">https://github.com/orbisgis/geoclimate</a>.
 *
 * This code is part of the GeoClimate project. GeoClimate is free software;
 * you can redistribute it and/or modify it under the terms of the GNU
 * Lesser General Public License as published by the Free Software Foundation;
 * version 3.0 of the License.
 *
 * GeoClimate is distributed in the hope that it will be useful, but
 * WITHOUT ANY WARRANTY; without even the implied warranty of MERCHANTABILITY or
 * FITNESS FOR A PARTICULAR PURPOSE. See the GNU Lesser General Public License
 * for more details <http://www.gnu.org/licenses/>.
 *
 *
 * For more information, please consult:
 * <a href="https://github.com/orbisgis/geoclimate">https://github.com/orbisgis/geoclimate</a>
 *
 */
package org.orbisgis.geoclimate.geoindicators

import groovy.transform.BaseScript
import org.locationtech.jts.geom.Geometry
import org.locationtech.jts.geom.prep.PreparedGeometry
import org.locationtech.jts.geom.prep.PreparedGeometryFactory
import org.locationtech.jts.operation.distance.IndexedFacetDistance
import org.orbisgis.data.jdbc.JdbcDataSource
import org.orbisgis.geoclimate.Geoindicators

import java.sql.SQLException

@BaseScript Geoindicators geoindicators


/**
 * Disaggregate a set of population values to a grid
 * Update the input grid table to add new population columns
 * @param inputGridTableName the building table
 * @param inputPopulation the spatial unit that contains the population to distribute
 * @param inputPopulationColumns the list of the columns to disaggregate
 * @return the input Grid table with the new population columns
 *
 * @author Erwan Bocher, CNRS
 */
String gridPopulation(JdbcDataSource datasource, String gridTable, String populationTable, List populationColumns = []) throws Exception {
    //temporary tables
    def gridTable_pop_sum = postfix "grid_pop_sum"
    def gridTable_area_sum = postfix "grid_area_sum"
    def gridTable_pop = postfix gridTable
    try {
        def BASE_NAME = "grid_with_population"
        def ID_RSU = "id_grid"
        def ID_POP = "id_pop"

        debug "Computing grid population"

        // The name of the outputTableName is constructed
        def outputTableName = postfix BASE_NAME

        //Indexing table
        datasource.createSpatialIndex(gridTable, "the_geom")
        datasource.createSpatialIndex(populationTable, "the_geom")
        def popColumns = []
        def sum_popColumns = []
        if (populationColumns) {
            datasource.getColumnNames(populationTable).each { col ->
                if (!["the_geom", "id_pop"].contains(col.toLowerCase()
                ) && populationColumns.contains(col.toLowerCase())) {
                    popColumns << "b.$col"
                    sum_popColumns << "sum((a.area_rsu * $col)/b.sum_area_rsu) as $col"
                }
            }
        } else {
            throw new IllegalArgumentException("Please set a list one column that contain population data to be disaggregated")
        }

        //Filtering the grid to get only the geometries that intersect the population table

        datasource.execute("""
                drop table if exists $gridTable_pop;
                CREATE TABLE $gridTable_pop AS SELECT 
                ST_AREA(ST_INTERSECTION(a.the_geom, st_force2D(b.the_geom)))  as area_rsu, a.$ID_RSU, 
                b.id_pop, ${popColumns.join(",")} from
                $gridTable as a, $populationTable as b where a.the_geom && b.the_geom and
                st_intersects(a.the_geom, b.the_geom);
                create index on $gridTable_pop ($ID_RSU);
                create index on $gridTable_pop ($ID_POP);
            """)

        //Aggregate population values
        datasource.execute("""drop table if exists $gridTable_pop_sum, $gridTable_area_sum;
            create table $gridTable_area_sum as select id_pop, sum(area_rsu) as sum_area_rsu
            from $gridTable_pop group by $ID_POP;
            create index on $gridTable_area_sum($ID_POP);
            create table $gridTable_pop_sum 
            as select a.$ID_RSU, ${sum_popColumns.join(",")} 
            from $gridTable_pop as a, $gridTable_area_sum as b where a.$ID_POP=b.$ID_POP group by $ID_RSU;
            CREATE INDEX ON $gridTable_pop_sum ($ID_RSU);
            DROP TABLE IF EXISTS $outputTableName;
            CREATE TABLE $outputTableName AS SELECT a.*, ${popColumns.join(",")} from $gridTable a  
            LEFT JOIN $gridTable_pop_sum  b on a.$ID_RSU=b.$ID_RSU;""")

        return outputTableName
    } catch (SQLException e) {
        throw new SQLException("Cannot compute the population on the grid", e)
    } finally {
        datasource.execute(" drop table if exists $gridTable_pop,$gridTable_pop_sum, $gridTable_area_sum ;")
    }
}


/**
 * Create a multi-scale grid and aggregate the LCZ_PRIMARY indicators for each level of the grid.
 * For each level, the adjacent cells are preserved as well as the number of urban and natural cells.
 * To distinguish between LCZ cells with the same count per level, a weight is used to select only one LCZ type
 * corresponding to their potential impact on heat
 *
 * @param datasource connection to the database
 * @param grid_indicators a grid that contains for each cell the LCZ_PRIMARY
 * @param id_grid grid cell column identifier
 * @param lod_levels list of the levels to compute, between 1 and 9. Default is [1].
 * A cell of the level n aggregates 3^n x 3^n cells of the input grid. Each level is computed from the input grid,
 * so a level can be requested without the previous ones
 * @param keep_base_level true to keep the columns of the input grid and to add the LCZ_PRIMARY of the 8 adjacent cells
 * and the LCZ_URBAN count at the input grid level. False to return only the grid identifier and the aggregated levels
 *
 * @return the initial grid with all aggregated values by levels and the indexes (row, col) for each levels
 * @author Erwan Bocher (CNRS)
 */
String multiscaleLCZGrid(JdbcDataSource datasource, String grid_indicators, String id_grid, List lod_levels = [1],
                         boolean keep_base_level = true) throws Exception {
    def tablesToDrop = []
    try {
        if (!grid_indicators) {
            throw new IllegalArgumentException("No grid_indicators table to aggregate the LCZ values")
        }
        if (!lod_levels || lod_levels.any { it < 1 || it > 9 }) {
            throw new IllegalArgumentException("The levels to aggregate the LCZ values must be between 1 and 9")
        }
        def levels = lod_levels.toSet().sort()
        def gridColumns = datasource.getColumnNames(grid_indicators)

        if (gridColumns.intersect(["LCZ_PRIMARY", "ID_ROW", "ID_COLUMN", id_grid]).size() == 0) {
            throw new IllegalArgumentException("The grid indicators table must contain the columns LCZ_PRIMARY, ID_ROW, $id_grid")
        }

        datasource.execute("""create index on $grid_indicators(id_row,id_col)""")
        ///First build the index levels for each cell of the input grid
        def grid_scaling_indices = postfix("grid_scaling_indices")
        def grid_levels_query = []
        int grid_offset = 3
        for (int i in levels) {
            int level = Math.pow(grid_offset, i)
            grid_levels_query << " (CAST (ABS(ID_ROW-1)/${level}  AS INT)+1) AS ID_ROW_LOD_$i," +
                    "(CAST (ABS(ID_COL-1)/${level} AS INT)+$i-1) AS ID_COL_LOD_$i"
        }

        //Query to find the LCZ_PRIMARY of the 8 adjacent cells
        def adjacent_cells_query = ["N" : [1, 0], "NE": [1, 1], "E": [0, 1], "SE": [-1, 1],
                                    "S" : [-1, 0], "SW": [-1, -1], "W": [0, -1], "NW": [1, -1]].collect { direction, offset ->
            """(SELECT LCZ_PRIMARY FROM $grid_indicators WHERE ID_ROW = a.ID_ROW + (${offset[0]})
    AND ID_COL = a.ID_COL + (${offset[1]})) AS LCZ_PRIMARY_$direction"""
        }

        tablesToDrop << grid_scaling_indices
        def tableLevelToJoin
        if (!keep_base_level) {
            //Compute only the indices for each levels
            //Compute only the indices for each levels and the 8 adjacent cells
            datasource.execute("""DROP TABLE IF EXISTS $grid_scaling_indices;
            CREATE TABLE $grid_scaling_indices as SELECT $id_grid, LCZ_PRIMARY, ${grid_levels_query.join(",")},
            ${adjacent_cells_query.join(",")}
            FROM $grid_indicators as a;""".toString())
            tableLevelToJoin = grid_scaling_indices
        } else {
            //Compute the indices for each levels and find the 8 adjacent cells
            datasource.execute("""DROP TABLE IF EXISTS $grid_scaling_indices;
        CREATE TABLE $grid_scaling_indices as SELECT *, ${grid_levels_query.join(",")},
        ${adjacent_cells_query.join(",")}
        FROM 
        $grid_indicators as a;  """.toString())
            //Add LCZ_URBAN count at this first level
            def LCZ_URBAN_first_level = postfix("LCZ_URBAN_first_level")
            datasource.execute("""DROP TABLE IF EXISTS $LCZ_URBAN_first_level;
        CREATE TABLE $LCZ_URBAN_first_level as SELECT *,
        (CASE WHEN LCZ_PRIMARY_N in (1,2,3,4,5,6,7,8,9,10,105) THEN 1 ELSE 0 END +
        CASE WHEN  LCZ_PRIMARY_NE in (1,2,3,4,5,6,7,8,9,10,105) THEN 1 ELSE 0 END +
        CASE WHEN  LCZ_PRIMARY_E in (1,2,3,4,5,6,7,8,9,10,105) THEN 1 ELSE 0 END +
        CASE WHEN  LCZ_PRIMARY_SE in (1,2,3,4,5,6,7,8,9,10,105) THEN 1 ELSE 0 END +
        CASE WHEN  LCZ_PRIMARY_S in (1,2,3,4,5,6,7,8,9,10,105) THEN 1 ELSE 0 END +
        CASE WHEN  LCZ_PRIMARY_SW in (1,2,3,4,5,6,7,8,9,10,105) THEN 1 ELSE 0 END +
        CASE WHEN  LCZ_PRIMARY_W in (1,2,3,4,5,6,7,8,9,10,105) THEN 1 ELSE 0 END +
        CASE WHEN  LCZ_PRIMARY_NW in (1,2,3,4,5,6,7,8,9,10,105) THEN 1 ELSE 0 END+
        CASE WHEN  LCZ_PRIMARY in (1,2,3,4,5,6,7,8,9,10,105) THEN 1 ELSE 0 END)  AS LCZ_URBAN 
        FROM $grid_scaling_indices """.toString())

            tableLevelToJoin = LCZ_URBAN_first_level
            tablesToDrop << LCZ_URBAN_first_level
        }

        //Process all level of details
        for (int i in levels) {
            //Index the level row and col
            datasource.execute("""
        CREATE INDEX IF NOT EXISTS ${grid_scaling_indices}_idx ON $grid_scaling_indices(id_row_lod_${i},id_col_lod_${i})""".toString())
            //First compute the number of cells by level of detail
            //Use the original grid to aggregate the data
            //A weight is used to select the LCZ value when the mode returns more than one possibility
            def lcz_count_lod = postfix("lcz_count_lod")
            tablesToDrop << lcz_count_lod
            datasource.execute(""" 
        DROP TABLE IF EXISTS $lcz_count_lod;
        CREATE TABLE $lcz_count_lod as
        SELECT  COUNT(*) FILTER (WHERE LCZ_PRIMARY IS NOT NULL) AS COUNT, LCZ_PRIMARY,
        ID_ROW_LOD_${i}, ID_COL_LOD_${i},
        CASE WHEN LCZ_PRIMARY=105 THEN 11
        WHEN LCZ_PRIMARY=107 THEN 12
        WHEN LCZ_PRIMARY=106 THEN 13
        WHEN LCZ_PRIMARY= 101 THEN 14
        WHEN LCZ_PRIMARY =102 THEN 15
        WHEN LCZ_PRIMARY IN (103,104) THEN 16
        ELSE LCZ_PRIMARY END AS weight_lcz
        FROM $grid_scaling_indices 
        WHERE LCZ_PRIMARY IS NOT NULL 
        GROUP BY ID_ROW_LOD_${i}, ID_COL_LOD_${i}, LCZ_PRIMARY;""".toString())

            //Select the LCZ values according the maximum number of cells and the weight
            //Note that we compute the number of cells for urban and cool LCZ
            def lcz_count_lod_mode = postfix("lcz_count_lod_mode")
            tablesToDrop << lcz_count_lod_mode
            datasource.execute(""" 
        CREATE INDEX ON $lcz_count_lod(ID_ROW_LOD_${i}, ID_COL_LOD_${i});
        DROP TABLE IF EXISTS  $lcz_count_lod_mode;    
        CREATE TABLE $lcz_count_lod_mode as
        select distinct on (ID_ROW_LOD_${i}, ID_COL_LOD_${i}) *,
        CAST((select sum(count) from  $lcz_count_lod where   
        LCZ_PRIMARY in (1,2,3,4,5,6,7,8,9,10,105) 
        and ID_ROW_LOD_${i} = a.ID_ROW_LOD_${i} and ID_COL_LOD_${i}= a.ID_COL_LOD_${i}) AS INT) AS LCZ_URBAN_LOD_${i},
        CAST((select sum(count) from  $lcz_count_lod where  
        LCZ_PRIMARY in (101,102,103,104,106,107) 
        and ID_ROW_LOD_${i} = a.ID_ROW_LOD_${i} and ID_COL_LOD_${i}= a.ID_COL_LOD_${i}) AS INT) AS LCZ_NATURAL_LOD_${i}
        from $lcz_count_lod as a
        order by count desc, ID_ROW_LOD_${i}, ID_COL_LOD_${i}, weight_lcz;""".toString())

            //Find the 8 adjacent cells for the current level
            def grid_lod_level_final = postfix("grid_lod_level_final")
            tablesToDrop << grid_lod_level_final
            datasource.execute("""
        CREATE INDEX on $lcz_count_lod_mode(ID_ROW_LOD_${i}, ID_COL_LOD_${i});
        DROP TABLE IF EXISTS $grid_lod_level_final;
        CREATE TABLE $grid_lod_level_final as select * EXCEPT(LCZ_PRIMARY, COUNT, weight_lcz), LCZ_PRIMARY AS LCZ_PRIMARY_LOD_${i},
        (SELECT LCZ_PRIMARY FROM $lcz_count_lod_mode WHERE ID_ROW_LOD_${i} = a.ID_ROW_LOD_${i}+1 AND ID_COL_LOD_${i}=a.ID_COL_LOD_${i}) AS LCZ_PRIMARY_N_LOD_${i},
        (SELECT LCZ_PRIMARY FROM $lcz_count_lod_mode WHERE ID_ROW_LOD_${i} = a.ID_ROW_LOD_${i}+1 AND ID_COL_LOD_${i}=a.ID_COL_LOD_${i}+1) AS LCZ_PRIMARY_NE_LOD_${i},
        (SELECT LCZ_PRIMARY FROM $lcz_count_lod_mode WHERE ID_ROW_LOD_${i} = a.ID_ROW_LOD_${i} AND ID_COL_LOD_${i}=a.ID_COL_LOD_${i}+1) AS LCZ_PRIMARY_E_LOD_${i},
        (SELECT LCZ_PRIMARY FROM $lcz_count_lod_mode WHERE ID_ROW_LOD_${i} = a.ID_ROW_LOD_${i}-1 AND ID_COL_LOD_${i}=a.ID_COL_LOD_${i}+1) AS LCZ_PRIMARY_SE_LOD_${i},
        (SELECT LCZ_PRIMARY FROM $lcz_count_lod_mode WHERE ID_ROW_LOD_${i} = a.ID_ROW_LOD_${i}-1 AND ID_COL_LOD_${i}=a.ID_COL_LOD_${i}) AS LCZ_PRIMARY_S_LOD_${i},
        (SELECT LCZ_PRIMARY FROM $lcz_count_lod_mode WHERE ID_ROW_LOD_${i} = a.ID_ROW_LOD_${i}-1 AND ID_COL_LOD_${i}=a.ID_COL_LOD_${i}-1) AS LCZ_PRIMARY_SW_LOD_${i},
        (SELECT LCZ_PRIMARY FROM $lcz_count_lod_mode WHERE ID_ROW_LOD_${i} = a.ID_ROW_LOD_${i} AND ID_COL_LOD_${i}=a.ID_COL_LOD_${i}-1) AS LCZ_PRIMARY_W_LOD_${i},
        (SELECT LCZ_PRIMARY FROM $lcz_count_lod_mode WHERE ID_ROW_LOD_${i} = a.ID_ROW_LOD_${i}+1 AND ID_COL_LOD_${i}=a.ID_COL_LOD_${i}-1) AS LCZ_PRIMARY_NW_LOD_${i},
     
        (SELECT LCZ_URBAN_LOD_${i} FROM $lcz_count_lod_mode WHERE ID_ROW_LOD_${i} = a.ID_ROW_LOD_${i}+1 AND ID_COL_LOD_${i}=a.ID_COL_LOD_${i}) AS LCZ_URBAN_N_LOD_${i},
        (SELECT LCZ_URBAN_LOD_${i} FROM $lcz_count_lod_mode WHERE ID_ROW_LOD_${i} = a.ID_ROW_LOD_${i}+1 AND ID_COL_LOD_${i}=a.ID_COL_LOD_${i}+1) AS LCZ_URBAN_NE_LOD_${i},
        (SELECT LCZ_URBAN_LOD_${i} FROM $lcz_count_lod_mode WHERE ID_ROW_LOD_${i} = a.ID_ROW_LOD_${i} AND ID_COL_LOD_${i}=a.ID_COL_LOD_${i}+1) AS LCZ_URBAN_E_LOD_${i},
        (SELECT LCZ_URBAN_LOD_${i} FROM $lcz_count_lod_mode WHERE ID_ROW_LOD_${i} = a.ID_ROW_LOD_${i}-1 AND ID_COL_LOD_${i}=a.ID_COL_LOD_${i}+1) AS LCZ_URBAN_SE_LOD_${i},
        (SELECT LCZ_URBAN_LOD_${i} FROM $lcz_count_lod_mode WHERE ID_ROW_LOD_${i} = a.ID_ROW_LOD_${i}-1 AND ID_COL_LOD_${i}=a.ID_COL_LOD_${i}) AS LCZ_URBAN_S_LOD_${i},
        (SELECT LCZ_URBAN_LOD_${i} FROM $lcz_count_lod_mode WHERE ID_ROW_LOD_${i} = a.ID_ROW_LOD_${i}-1 AND ID_COL_LOD_${i}=a.ID_COL_LOD_${i}-1) AS LCZ_URBAN_SW_LOD_${i},
        (SELECT LCZ_URBAN_LOD_${i} FROM $lcz_count_lod_mode WHERE ID_ROW_LOD_${i} = a.ID_ROW_LOD_${i} AND ID_COL_LOD_${i}=a.ID_COL_LOD_${i}-1) AS LCZ_URBAN_W_LOD_${i},
        (SELECT LCZ_URBAN_LOD_${i} FROM $lcz_count_lod_mode WHERE ID_ROW_LOD_${i} = a.ID_ROW_LOD_${i}+1 AND ID_COL_LOD_${i}=a.ID_COL_LOD_${i}-1) AS LCZ_URBAN_NW_LOD_${i}
     
         FROM  $lcz_count_lod_mode as a;  """.toString())

            //Join the final grid level with the original grid
            //All the cells are kept, even if there is no LCZ for the current level
            def grid_level_join = postfix("grid_level_join")
            datasource.execute("""
        CREATE INDEX IF NOT EXISTS ${tableLevelToJoin}_idx ON $tableLevelToJoin (ID_ROW_LOD_${i}, ID_COL_LOD_${i});
        create index on $grid_lod_level_final(ID_ROW_LOD_${i}, ID_COL_LOD_${i});
        DROP TABLE IF EXISTS $grid_level_join;
        CREATE TABLE $grid_level_join as 
        select a.*, b.* EXCEPT(ID_ROW_LOD_${i}, ID_COL_LOD_${i}) 
        from $tableLevelToJoin as a left join $grid_lod_level_final as b 
        on a.ID_ROW_LOD_${i} = b.ID_ROW_LOD_${i} and a.ID_COL_LOD_${i}= b.ID_COL_LOD_${i};
        """.toString())
            //The joined table of the previous level is not needed anymore
            tablesToDrop << tableLevelToJoin
            tableLevelToJoin = grid_level_join
        }
        if (!keep_base_level) {
            datasource.execute("ALTER TABLE $tableLevelToJoin DROP COLUMN LCZ_PRIMARY".toString())
        }
        return tableLevelToJoin
    } catch (SQLException e) {
        throw new SQLException("Cannot aggregate the LCZ_PRIMARY indicators to new grid levels", e)
    } finally {
        datasource.dropTable(tablesToDrop)
    }
}


/**
 * Compute the distance from each grid cell to the edge of a polygon
 *
 * @param datasource a connection to the database
 * @param input_polygons a set of polygons
 * @param grid a regular grid
 * @param id_grid name of the unique identifier column for the cells of the grid
 * @author Erwan Bocher (CNRS)
 * TODO : convert this method as a function table in H2GIS
 */
String gridDistances(JdbcDataSource datasource, String input_polygons, String grid, String id_grid, boolean keep_geometry = true,
                     String distance_polygons = null) throws Exception {
    if (!input_polygons) {
        throw new IllegalArgumentException("The input polygons cannot be null or empty")
    }
    if (!grid) {
        throw new IllegalArgumentException("The grid cannot be null or empty")
    }
    if (!id_grid) {
        throw new IllegalArgumentException("Please set the column name identifier for the grid cells")
    }
    try {
        int epsg = datasource.getSrid(grid)
        def outputTableName = postfix("grid_distances")
        IndexedFacetDistance polygonsFacetDistance = null
        if (distance_polygons) {
            Geometry distance_geom = datasource.firstRow("SELECT ST_ACCUM(the_geom) AS the_geom FROM $distance_polygons".toString())?.the_geom
            if (!distance_geom || distance_geom.isEmpty()) {
                throw new IllegalArgumentException("The polygons used to compute the distance cannot be empty")
            }
            polygonsFacetDistance = new IndexedFacetDistance(distance_geom)
        }

        if (keep_geometry) {
            datasource.execute(""" DROP TABLE IF EXISTS $outputTableName;
        CREATE TABLE $outputTableName (THE_GEOM GEOMETRY,$id_grid INT, DISTANCE FLOAT);
        """.toString())

            datasource.createSpatialIndex(grid)
            def selectCells = "SELECT the_geom, ${id_grid} as id from $grid where ? && the_geom".toString()
            def insertDistance = "INSERT INTO $outputTableName VALUES (:the_geom, :id, :distance)".toString()
            datasource.withBatch(1000, insertDistance) { psDistance ->
                datasource.eachRow("SELECT the_geom from $input_polygons".toString()) { row ->
                    Geometry geom = row.the_geom
                    if (geom) {
                        geom.setSRID(epsg)
                        PreparedGeometry prepGEom = PreparedGeometryFactory.prepare(geom)
                        IndexedFacetDistance indexedFacetDistance = polygonsFacetDistance ?: new IndexedFacetDistance(geom)
                        datasource.eachRow(selectCells, [geom]) { cell ->
                            Geometry cell_geom = cell.the_geom
                            if (prepGEom.intersects(cell_geom.getCentroid())) {
                                double distance = indexedFacetDistance.distance(cell_geom.getCentroid())
                                cell_geom.setSRID(epsg)
                                psDistance.addBatch([the_geom: cell_geom, id: cell.id, distance: distance])
                            }
                        }
                    }
                }
            }
        } else {
            datasource.execute(""" DROP TABLE IF EXISTS $outputTableName;
        CREATE TABLE $outputTableName ($id_grid INT, DISTANCE FLOAT);
        """.toString())
            datasource.createSpatialIndex(grid)
            def selectCells = "SELECT the_geom, ${id_grid} as id from $grid where ? && the_geom".toString()
            def insertDistance = "INSERT INTO $outputTableName VALUES (:id, :distance)".toString()
            datasource.withBatch(1000, insertDistance) { psDistance ->
                datasource.eachRow("SELECT the_geom from $input_polygons".toString()) { row ->
                    Geometry geom = row.the_geom
                    if (geom) {
                        geom.setSRID(epsg)
                        PreparedGeometry prepGEom = PreparedGeometryFactory.prepare(geom)
                        IndexedFacetDistance indexedFacetDistance = polygonsFacetDistance ?: new IndexedFacetDistance(geom)
                        datasource.eachRow(selectCells, [geom]) { cell ->
                            Geometry cell_geom = cell.the_geom.getCentroid()
                            if (prepGEom.intersects(cell_geom)) {
                                double distance = indexedFacetDistance.distance(cell_geom)
                                psDistance.addBatch([id: cell.id, distance: distance])
                            }
                        }
                    }
                }
            }
        }
        return outputTableName
    } catch (SQLException e) {
        throw new SQLException("Cannot compute the grid distances", e)
    }
}

/**
 * Format the grid_indicators table to the TARGET land schema
 *
 * List of TARGET columns :
 * FID – cell identifier, unique numerical number for each grid point (can start at 0 or 1)
 * roof – fractional roof planar area
 * road – fractional road planar area
 * watr – factional water planar area
 * conc – fractional concrete planar area
 * veg – fractional tree planar area
 * dry – fractional dry grass area
 * irr – fractional irrigated grass/low vegetation area
 * H – average building height (m)
 * W – average street width, distance between buildings (m)
 *
 * @param datasource input database
 * @param gridTable input grid_indicators
 * @param resolution grid resolution in meters
 * @param land_superposition_grid Map defining land superpositions (eg. high vegetation and low vegetation)
 * @return raw target grid
 *
 * @author Erwan Bocher, CNRS
 */
String formatGrid4Target(JdbcDataSource datasource, String gridTable, float resolution, Map superpositions) throws Exception{
    // Put to upper case the land type defined in the superposition map
    def superpositions_upper = [:]
    superpositions.each {key, values ->
        superpositions_upper[key.toUpperCase()] = values.collect { it.toUpperCase() }
    }

    //Format target landcover
    def grid_target = postfix("grid_target")
    try {

        String roof_column = "BUILDING_FRACTION"
        String veg_column = "HIGH_VEGETATION_FRACTION"
        List high_vegetation_superposition = superpositions.get("high_vegetation")
        high_vegetation_superposition.each {it->
            if(it=="building"){
                roof_column+= "+ high_vegetation_${it}_fraction "
            }else if(it=="road"){
                veg_column+=" + high_vegetation_${it}_fraction "
            }else if(it=="rail"){
                veg_column+=" + high_vegetation_${it}_fraction "
            }else if(it=="water_permanent"){
                veg_column+=" + high_vegetation_${it}_fraction "
            }else if(it=="water_intermittent"){
                veg_column+=" + high_vegetation_${it}_fraction "
            }else if(it=="low_vegetation"){
                veg_column+=" + high_vegetation_${it}_fraction "
            }else if(it=="impervious"){
                veg_column+=" + high_vegetation_${it}_fraction "
            }
        }
        datasource.execute("""
                            DROP TABLE IF EXISTS ${grid_target};
                            CREATE TABLE ${grid_target} as SELECT
                            THE_GEOM,
                            ID_COL, ID_ROW,
                            CAST(row_number() over(ORDER BY ID_ROW DESC) as integer) as "FID",
                            ${roof_column} AS "roof",
                            ROAD_FRACTION AS "road",
                            WATER_PERMANENT_FRACTION  AS "watr",
                            IMPERVIOUS_FRACTION + RAIL_FRACTION + UNDEFINED_FRACTION  AS "conc",
                            ${veg_column} AS "Veg",                
                            LOW_VEGETATION_FRACTION  AS "dry",
                            0  AS "irr",
                            AVG_HEIGHT_ROOF_AREA_WEIGHTED AS "H",                            
                            STREET_WIDTH AS "W"
                            FROM ${gridTable} 
                            """)

        return grid_target
    }catch (SQLException e){
        //We create an empty table
        datasource.execute("""CREATE TABLE $grid_target (FID INT, ID_COL INT, ID_ROW INT, THE_GEOM GEOMETRY,
        "roof" VARCHAR, "road" VARCHAR, "watr" VARCHAR, "conc" VARCHAR,
        "Veg" VARCHAR, "dry" VARCHAR, "irr" VARCHAR , "H" VARCHAR, "W" VARCHAR)""")
    }
}