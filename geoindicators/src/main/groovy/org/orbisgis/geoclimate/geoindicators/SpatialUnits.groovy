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
import jts.CoverageCleaner
import org.h2.value.ValueDouble
import org.h2.value.ValueGeometry
import org.h2gis.functions.spatial.create.ST_MakeGrid
import org.locationtech.jts.geom.Geometry
import org.orbisgis.data.H2GIS
import org.orbisgis.data.POSTGIS
import org.orbisgis.data.jdbc.JdbcDataSource
import org.orbisgis.geoclimate.Geoindicators

import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.SQLException

import static org.h2gis.network.functions.ST_ConnectedComponents.getConnectedComponents

@BaseScript Geoindicators geoindicators


/**
 * This process is used to create the Topographical Spatial Units used reference spatial units (RSU)
 *
 *
 * @param datasource A connection to a database
 * @param zone The zone table to keep the RSU inside
 * Default value is empty so all RSU are kept.
 * @param area TSU less or equals than area are removed, default 1d
 * @param road The road table to be processed
 * @param rail The rail table to be processed
 * @param vegetation The vegetation table to be processed
 * @param water The water table to be processed
 * @param sea_land_mask The table to distinguish sea from land
 * @param urban_areas The table to distinguish the urban areas
 * @param surface_vegetation A double value to select the vegetation geometry areas.
 * Expressed in geometry unit of the vegetationTable, default 10000
 * @param surface_hydro A double value to select the hydrographic geometry areas.
 * Expressed in geometry unit of the vegetationTable, default 2500
 * @param surface_urban_areas A double value to select the urban  areas.
 * Expressed in geometry unit of the urban_areas table, default 10000
 * @param prefixName A prefix used to name the output table
 * @param holeMaxArea The small TSU that fill a hole of another TSU are merged into it if the area of their
 * maximum inscribed circle is lower than this value, default 5000. Set 0 to disable the merging.
 * @param holeMaxWaterFraction These TSU are merged only if their water fraction is lower than this value, default 0.9
 *
 * @return A database table name and the name of the column ID
 */
String createTSU(JdbcDataSource datasource, String zone,
                 double area = 1d, String road, String rail, String vegetation,
                 String water, String sea_land_mask, String urban_areas,
                 double surface_vegetation, double surface_hydro, double surface_urban_areas, String prefixName,
                 double holeMaxArea = 5000d, double holeMaxWaterFraction = 0.9d) throws Exception {

    def tablesToDrop = []
    try {
        def BASE_NAME = "rsu"
        debug "Creating the reference spatial units"
        // The name of the outputTableName is constructed
        def outputTableName = prefix prefixName, BASE_NAME
        datasource.execute("""DROP TABLE IF EXISTS $outputTableName;""")

        def tsuDataPrepared = prepareTSUData(datasource,
                zone, road, rail,
                vegetation, water, sea_land_mask, urban_areas, surface_vegetation, surface_hydro, surface_urban_areas, prefixName)

        tablesToDrop << tsuDataPrepared
        def tsuTableName = Geoindicators.SpatialUnits.createTSU(datasource, tsuDataPrepared,zone,
                area, prefixName)
        tablesToDrop << tsuTableName
        datasource.dropTable(tsuDataPrepared)

        // Merge the small hole TSU, that are not mainly water, into the TSU that contains them
        def rsuTableName = tsuTableName
        if (holeMaxArea > 0) {
            rsuTableName = mergeHoleTSU(datasource, tsuTableName, water, holeMaxArea, holeMaxWaterFraction, prefixName)
            // Dropped if an error occurs: once renamed, this name no longer exists
            tablesToDrop << rsuTableName
            datasource.dropTable(tsuTableName)
        }

        datasource.execute("""ALTER TABLE $rsuTableName RENAME TO $outputTableName;""")

        debug "Reference spatial units table created"

        return outputTableName
    } catch (SQLException e) {
        throw new SQLException("Cannot compute the TSU", e)
    } finally {
        datasource.dropTable(tablesToDrop)
    }
}

/**
 * This process is used to create the Topographical Spatial Units (TSU)
 *
 * @param inputTableName The input spatial table to be processed
 * @param zone The zone table to keep the TSU inside
 * Default value is empty so all TSU are kept.
 * @param prefixName A prefix used to name the output table
 * @param datasource A connection to a database
 * @param area TSU less or equals than area are removed
 * @return A database table name and the name of the column ID
 */
String createTSU(JdbcDataSource datasource, String inputTableName, String zone,
                 double area = 1d, String prefixName) throws Exception {
    def COLUMN_ID_NAME = "id_rsu"
    def BASE_NAME = "tsu"

    debug "Creating the reference spatial units"
    // The name of the outputTableName is constructed
    def outputTableName = prefix prefixName, BASE_NAME
    def tablesToDRop =[]

    if (!inputTableName) {
        throw new IllegalArgumentException("The input data to compute the TSU cannot be null or empty")
    }
    def epsg = datasource.getSrid(inputTableName)

    if (area <= 0) {
        throw new IllegalArgumentException("The area value to filter the TSU must be greater to 0")
    }
    // Create the polygons
    def polygon_width_tolerance = 0.01
    def bufferParams = "'quad_segs=2 endcap=flat join=mitre'"
    def source_polygons_tsu = postfix("source_polygons_tsu")
    tablesToDRop<<source_polygons_tsu
    datasource.execute("""DROP TABLE IF EXISTS $source_polygons_tsu;
        CREATE TABLE $source_polygons_tsu AS
            SELECT $COLUMN_ID_NAME, the_geom
            FROM (SELECT CAST((row_number() over()) as Integer) AS $COLUMN_ID_NAME,
                         ST_BUFFER(ST_BUFFER(p.the_geom, -$polygon_width_tolerance, $bufferParams), $polygon_width_tolerance, $bufferParams) AS the_geom
                  FROM ST_EXPLODE('(SELECT ST_POLYGONIZE(ST_UNION(ST_ACCUM(the_geom))) AS the_geom
                                    FROM $inputTableName)') AS p
                  WHERE ST_AREA(p.the_geom) > $area) AS foo
            WHERE NOT ST_ISEMPTY(the_geom)""".toString())

    // Kept only the polygons in the zone
    if (zone) {
        datasource.createSpatialIndex(source_polygons_tsu, "the_geom")
        def tsu_in_zone = postfix("tsu_in_zone")
        datasource.execute("""DROP TABLE IF EXISTS $tsu_in_zone;
            CREATE TABLE $tsu_in_zone AS
                SELECT o.$COLUMN_ID_NAME, o.the_geom
                FROM $source_polygons_tsu o, $zone z
                WHERE o.the_geom && z.the_geom
                AND ST_INTERSECTS(z.the_geom, ST_POINTONSURFACE(o.the_geom));
            DROP TABLE IF EXISTS $source_polygons_tsu;
            ALTER TABLE $tsu_in_zone RENAME TO $source_polygons_tsu;
            """.toString())
        tablesToDRop<<tsu_in_zone
    }

    // Use CoverageCleaner to remove the gaps and snap the TSU
    //    - the polygons are snapped and noded together, so neighbouring TSU share exactly the same edges,
    //    - every gap narrower than 2 * polygon_width_tolerance (the removed thin parts) is merged
    //      into the adjacent TSU with which it shares the longest border.
    List<Geometry> opened = []
    datasource.eachRow("SELECT the_geom FROM $source_polygons_tsu ORDER BY $COLUMN_ID_NAME".toString()) { row ->
        opened << (row.the_geom as Geometry)
    }
    Geometry[] cleaned = opened ? CoverageCleaner.cleanGapWidth(opened as Geometry[], (2 * polygon_width_tolerance) as double) : new Geometry[0]

    //Save the results in the output table
    datasource.execute("""DROP TABLE IF EXISTS $outputTableName;
        CREATE TABLE $outputTableName ($COLUMN_ID_NAME INTEGER, the_geom GEOMETRY${epsg > 0 ? "(GEOMETRY, $epsg)" : ""});
        """.toString())
    datasource.withBatch(1000, "INSERT INTO $outputTableName ($COLUMN_ID_NAME, the_geom) VALUES (?, ?)".toString()) { ps ->
        int id = 1
        for (Geometry geom : cleaned) {
            if (geom == null || geom.isEmpty()) {
                continue
            }
            geom.setSRID(epsg)
            ps.addBatch([id++, geom])
        }
    }
    datasource.dropTable(tablesToDRop)
    debug "Reference spatial units table created"
    return outputTableName
}

/**
 * This process is used to prepare the input abstract model
 * in order to compute the Topographical Spatial Units (TSU)
 *
 * @param zone The area of zone to be processed
 * @param zone_extended the extended zone defined by the user to avoid border errors
 * @param road The road table to be processed
 * @param rail The rail table to be processed
 * @param vegetation The vegetation table to be processed
 * @param water The hydrographic table to be processed
 * @param water The sea mask to be processed
 * @param water The urban areas table to be processed
 * @param surface_vegetation A double value to select the vegetation geometry areas.
 * Expressed in geometry unit of the vegetationTable. 10000 m² seems correct.
 * @param sea_land_mask The table to distinguish sea from land
 * @param surface_hydro A double value to select the hydrographic geometry areas.
 * Expressed in geometry unit of the vegetationTable. 2500 m² seems correct.
 * @param prefixName A prefix used to name the output table
 * @param datasource A connection to a database
 * @param outputTableName The name of the output table
 * @return A database table name.
 */
String prepareTSUData(JdbcDataSource datasource, String zone, String road, String rail,
                      String vegetation, String water, String sea_land_mask, String urban_areas,
                      double surface_vegetation, double surface_hydro,
                      double surface_urban_areas,
                      String prefixName = "unified_abstract_model")
        throws Exception {
    if (surface_vegetation < 0) {
        throw new IllegalArgumentException("The surface of vegetation must be greater or equal than 0 m²")
    }
    if (surface_hydro < 0) {
        throw new IllegalArgumentException("The surface of water must be greater or equal than 0 m²")
    }

    if (surface_urban_areas < 0) {
        throw new IllegalArgumentException("The surface of urban areas must be greater or equal than 0 m²")
    }

    try {
        def BASE_NAME = "prepared_tsu_data"
        debug "Preparing the abstract model to build the TSU"

        // The name of the outputTableName is constructed
        def outputTableName = prefix prefixName, BASE_NAME

        // Create temporary table names (for tables that will be removed at the end of the method)
        def vegetation_tmp
        def hydrographic_tmp

        def queryCreateOutputTable = [:]
        def dropTableList = []
        def numberZone =numberZone=datasource.firstRow("SELECT COUNT(*) AS nb FROM $zone".toString()).nb
        if (numberZone == 1) {
            def epsg = datasource.getSrid(zone)
            //Add the land mask
            if (sea_land_mask && datasource.hasTable(sea_land_mask)) {
                debug "Preparing land mask..."
                queryCreateOutputTable += [land_mask_tmp: "(SELECT ST_ToMultiLine(THE_GEOM) FROM $sea_land_mask where type ='land')"]
            }
            if (vegetation && datasource.hasTable(vegetation)) {
                debug "Preparing vegetation..."
                if (datasource.getColumnNames(vegetation)) {
                    vegetation_tmp = postfix "vegetation_tmp"
                    def vegetation_graph = postfix "vegetation_graph"
                    def subGraphTableNodes = postfix vegetation_graph, "NODE_CC"
                    def subGraphTableEdges = postfix vegetation_graph, "EDGE_CC"
                    def subGraphBlocksLow = postfix "subgraphblocks_low"
                    def subGraphBlocksHigh = postfix "subgraphblocks_high"

                    datasource.execute("DROP TABLE IF EXISTS   $vegetation_tmp, $vegetation_graph, $subGraphTableNodes, $subGraphTableEdges, $subGraphBlocksLow, $subGraphBlocksHigh")

                    datasource.createIndex(vegetation, "ID_VEGET")
                    datasource.createSpatialIndex(vegetation, "THE_GEOM")
                    datasource.execute("""          
                    CREATE TABLE $vegetation_graph (EDGE_ID SERIAL, START_NODE INT, END_NODE INT) AS 
                    SELECT CAST((row_number() over()) as Integer), START_NODE, END_NODE
                    FROM (SELECT a.ID_VEGET as START_NODE, b.ID_VEGET AS END_NODE 
                    FROM $vegetation  AS a, $vegetation AS b 
                    WHERE a.ID_VEGET <>b.ID_VEGET AND a.the_geom && b.the_geom 
                    AND ST_INTERSECTS(b.the_geom,a.the_geom)
                    UNION ALL
                    SELECT a.ID_VEGET as START_NODE, a.ID_VEGET AS END_NODE 
                    FROM $vegetation  AS a);
                    """)

                    //Recherche des clusters
                    getConnectedComponents(datasource.getConnection(), vegetation_graph, "undirected")

                    //Unify vegetation geometries that share a boundary
                    debug "Merging spatial clusters..."
                    //Processing low vegetation
                    datasource.execute("""
                    CREATE INDEX ON $subGraphTableNodes (NODE_ID);
                    CREATE TABLE $subGraphBlocksLow AS SELECT ST_ToMultiLine(ST_UNION(ST_ACCUM(A.THE_GEOM))) AS THE_GEOM
                    FROM $vegetation A, $subGraphTableNodes B
                    WHERE a.ID_VEGET=b.NODE_ID AND a.HEIGHT_CLASS= 'low' GROUP BY B.CONNECTED_COMPONENT 
                    HAVING SUM(st_area(A.THE_GEOM)) >= $surface_vegetation;""")

                    //Processing high vegetation
                    datasource.execute("""
                CREATE TABLE $subGraphBlocksHigh AS SELECT ST_ToMultiLine(ST_UNION(ST_ACCUM(A.THE_GEOM))) AS THE_GEOM
                FROM $vegetation A, $subGraphTableNodes B
                WHERE a.ID_VEGET=b.NODE_ID AND a.HEIGHT_CLASS= 'high' GROUP BY B.CONNECTED_COMPONENT 
                HAVING SUM(st_area(A.THE_GEOM)) >= $surface_vegetation;""")

                    debug "Creating the vegetation block table..."

                    datasource.execute("""DROP TABLE IF EXISTS $vegetation_tmp; 
                    CREATE TABLE $vegetation_tmp (THE_GEOM GEOMETRY) 
                    AS SELECT ST_ToMultiLine(the_geom) FROM $subGraphBlocksLow
                    UNION ALL SELECT ST_ToMultiLine(the_geom) FROM $subGraphBlocksHigh
                    UNION ALL SELECT  ST_ToMultiLine(ST_REMOVEHOLES(a.the_geom)) as the_geom FROM $vegetation a 
                    LEFT JOIN $subGraphTableNodes b ON a.ID_VEGET = b.NODE_ID WHERE b.NODE_ID IS NULL 
                    AND st_area(a.the_geom)>=$surface_vegetation;
                    DROP TABLE $subGraphTableNodes,$subGraphTableEdges, $vegetation_graph, $subGraphBlocksLow, $subGraphBlocksHigh;""")
                    queryCreateOutputTable += [vegetation_tmp: "(SELECT the_geom FROM $vegetation_tmp)"]
                    dropTableList.addAll([vegetation_tmp])
                }
            }

            if (water && datasource.hasTable(water)) {
                if (datasource.getColumnNames(water).size() > 0) {
                    //Extract water
                    debug "Preparing hydrographic..."
                    hydrographic_tmp = postfix "hydrographic_tmp"
                    def water_graph = postfix "water_graphes"
                    def subGraphTableNodes = postfix water_graph, "NODE_CC"
                    def subGraphTableEdges = postfix water_graph, "EDGE_CC"
                    def subGraphBlocks = postfix "subgraphblocks"

                    datasource "DROP TABLE IF EXISTS  $hydrographic_tmp, $water_graph, $subGraphTableNodes, $subGraphTableEdges, $subGraphBlocks".toString()

                    datasource.createIndex(water, "ID_WATER")
                    datasource.createSpatialIndex(water, "THE_GEOM")
                    datasource.execute("""          
                    CREATE TABLE $water_graph (EDGE_ID SERIAL, START_NODE INT, END_NODE INT) AS 
                    SELECT CAST((row_number() over()) as Integer), START_NODE, END_NODE
                    FROM (SELECT a.ID_WATER as START_NODE, b.ID_WATER AS END_NODE 
                    FROM $water  AS a, $water AS b 
                    WHERE a.ID_WATER <>b.ID_WATER AND a.the_geom && b.the_geom 
                    AND ST_INTERSECTS(b.the_geom,a.the_geom) and a.ZINDEX=0
                    UNION ALL SELECT a.ID_WATER as START_NODE, a.ID_WATER AS END_NODE 
                    FROM $water  AS a);""")

                    //Recherche des clusters
                    getConnectedComponents(datasource.getConnection(), water_graph, "undirected")

                    //Unify water geometries that share a boundary
                    debug "Merging spatial clusters..."

                    datasource.execute( """
                    CREATE INDEX ON $subGraphTableNodes (NODE_ID);
                    CREATE TABLE $subGraphBlocks AS SELECT ST_ToMultiLine(ST_UNION(ST_ACCUM(A.THE_GEOM))) AS THE_GEOM
                    FROM $water A, $subGraphTableNodes B
                    WHERE a.ID_WATER=b.NODE_ID 
                    GROUP BY B.CONNECTED_COMPONENT 
                    HAVING SUM(st_area(A.THE_GEOM)) >= $surface_hydro;                   
                    DROP TABLE $subGraphTableNodes,$subGraphTableEdges, $water_graph""")
                    debug "Creating the water block table..."
                    queryCreateOutputTable += [hydrographic_tmp: "(SELECT the_geom FROM $subGraphBlocks)"]
                    dropTableList.addAll([subGraphBlocks])
                }
            }

            if (road && datasource.hasTable(road)) {
                debug "Preparing road..."
                if (datasource.getColumnNames(road).size() > 0) {
                    queryCreateOutputTable += [road_tmp: "(SELECT ST_ToMultiLine(THE_GEOM) FROM $road where (zindex=0 or crossing in ('bridge', 'crossing')) " +
                            "and type not in ('track','service', 'path', 'cycleway', 'steps', 'footway', 'pedestrian', 'ferry') and tunnel=0)"]
                }
            }

            if (rail && datasource.hasTable(rail)) {
                debug "Preparing rail..."
                if (datasource.getColumnNames(rail).size() > 0) {
                    queryCreateOutputTable += [rail_tmp: "(SELECT ST_ToMultiLine(THE_GEOM) FROM $rail where (zindex=0 and usage='main') or (crossing = 'bridge' and usage='main'))"]
                }
            }
            if (urban_areas && datasource.hasTable(urban_areas)) {
                if (datasource.getColumnNames(urban_areas).size() > 0) {
                    debug "Preparing urban areas..."
                    queryCreateOutputTable += [urban_areas_tmp: "(SELECT ST_ToMultiLine(THE_GEOM) FROM $urban_areas WHERE st_area(the_geom)>=$surface_urban_areas and type not in ('social_building'))"]
                }
            }
            // The input table that contains the geometries to be transformed as TSU
            debug "Grouping all tables..."
            if (queryCreateOutputTable) {
                datasource """
                        DROP TABLE if exists $outputTableName;
                        CREATE TABLE $outputTableName(the_geom GEOMETRY) AS 
                            (
                                SELECT st_setsrid(ST_ToMultiLine(THE_GEOM),$epsg) as the_geom
                                FROM $zone) 
                            UNION ALL ${queryCreateOutputTable.values().join(' union ')};
                        DROP TABLE IF EXISTS ${queryCreateOutputTable.keySet().join(' , ')}
                """.toString()
            } else {
                datasource.execute("""DROP TABLE if exists $outputTableName;
            CREATE TABLE $outputTableName(the_geom GEOMETRY) AS (SELECT st_setsrid(ST_ToMultiLine(THE_GEOM),$epsg) 
            FROM $zone);""")
            }
            if (dropTableList) {
                datasource "DROP TABLE IF EXISTS ${dropTableList.join(',')};".toString()
            }
            debug "TSU created..."

        } else {
            error "Cannot compute the TSU. The input zone table must have one row."
            outputTableName = null
        }
        return outputTableName
    } catch (SQLException e) {
        throw new SQLException("Cannot prepare the TSU data", e)
    }
}

/**
 * This process is used to merge the geometries that touch each other
 *
 * @param datasource A connexion to a database (H2GIS, PostGIS, ...) where are stored the input Table and in which
 * the resulting database will be stored
 * @param inputTableName The input table tos create the block (group of geometries)
 * @param snappingTolerance A distance to group the geometries
 * @param prefixName A prefix used to name the output table
 * @param outputTableName The name of the output table
 * @return A database table name and the name of the column ID
 */
String createBlocks(JdbcDataSource datasource, String inputTableName,
                    double snappingTolerance = 0.0d, String prefixName = "block") throws Exception {

    def BASE_NAME = "blocks"

    debug "Creating the blocks..."

    def columnIdName = "id_block"

    // The name of the outputTableName is constructed
    def outputTableName = prefix prefixName, BASE_NAME
    //Find all neighbors for each building
    debug "Building index to perform the process..."
    datasource.createSpatialIndex(inputTableName, "the_geom")
    datasource.createIndex(inputTableName, "id_build")

    debug "Building spatial clusters..."

    // Create temporary table names (for tables that will be removed at the end of the method)
    def graphTable = postfix "spatial_clusters"
    def subGraphTableNodes = postfix graphTable, "NODE_CC"
    def subGraphTableEdges = postfix graphTable, "EDGE_CC"
    def subGraphBlocks = postfix "subgraphblocks"

    datasource.execute("""
                DROP TABLE IF EXISTS $graphTable; 
                CREATE TABLE $graphTable (EDGE_ID SERIAL, START_NODE INT, END_NODE INT) AS 
                    SELECT CAST((row_number() over()) as Integer), a.id_build as START_NODE, b.id_build AS END_NODE
                    FROM $inputTableName AS a, $inputTableName AS b 
                    WHERE a.id_build<>b.id_build AND a.the_geom && b.the_geom 
                    AND ST_DWITHIN(b.the_geom,a.the_geom, $snappingTolerance);
        """)

    datasource.execute( "DROP TABLE IF EXISTS $subGraphTableEdges, $subGraphTableNodes;")

    getConnectedComponents(datasource.getConnection(), graphTable, "undirected")

    //Unify buildings that share a boundary
    debug "Merging spatial clusters..."

    if (snappingTolerance > 0) {
        datasource """
                    CREATE INDEX ON $subGraphTableNodes (NODE_ID);
                    DROP TABLE IF EXISTS $subGraphBlocks;
                    CREATE TABLE $subGraphBlocks AS
                        SELECT ST_UNION(ST_ACCUM(ST_buffer(A.THE_GEOM, $snappingTolerance,2))) AS THE_GEOM
                        FROM $inputTableName A, $subGraphTableNodes B
                        WHERE A.id_build=B.NODE_ID GROUP BY B.CONNECTED_COMPONENT;
            """.toString()
    } else {
        datasource """
        CREATE INDEX ON $subGraphTableNodes (NODE_ID);
        DROP TABLE IF EXISTS $subGraphBlocks;
        CREATE TABLE $subGraphBlocks
        AS SELECT ST_UNION(ST_ACCUM(ST_MAKEVALID(A.THE_GEOM))) AS THE_GEOM
        FROM $inputTableName A, $subGraphTableNodes B
        WHERE A.id_build=B.NODE_ID GROUP BY B.CONNECTED_COMPONENT;""".toString()
    }
    //Create the blocks
    debug "Creating the block table..."

    def blocks = postfix("blocks")
    datasource.execute("""DROP TABLE IF EXISTS $blocks;
        CREATE TABLE $blocks as         
        SELECT st_force2d(ST_MAKEVALID(THE_GEOM)) as the_geom FROM $subGraphBlocks
        UNION ALL (SELECT st_force2d(ST_MAKEVALID(a.the_geom)) as the_geom FROM $inputTableName a 
        LEFT JOIN $subGraphTableNodes b ON a.id_build = b.NODE_ID WHERE b.NODE_ID IS NULL);""".toString())

    //Don't forget to explode the blocks
    datasource.execute("""DROP TABLE IF EXISTS $outputTableName; 
        CREATE TABLE $outputTableName ($columnIdName SERIAL, THE_GEOM GEOMETRY) 
        AS SELECT CAST((row_number() over()) as Integer), the_geom FROM st_explode('$blocks')
        where st_area(the_geom) > 0 ;""".toString())

    // Temporary tables are deleted
    datasource """DROP TABLE IF EXISTS  $graphTable, 
                    $subGraphBlocks, $subGraphTableNodes, $subGraphTableEdges,$blocks;""".toString()

    debug "The blocks have been created"
    return outputTableName
}
/**
 * This process is used to spatially link polygons coming from two tables. It may be used to find the relationships
 * between a building and a block, a building and a RSU but also between a building from a first dataset and a building
 * from a second dataset (the datasets may come from a different data provider or from a different year).
 *
 * @param datasource A connexion to a database (H2GIS, PostGIS, ...) where are stored the input Table and in which
 * the resulting database will be stored
 * @param sourceTable A first input table where are stored polygons (note that all columns will be conserved in the resulting table)
 * @param targetTable A second input table where are stored polygons
 * @param idColumnTarget The column name where is stored the ID of table target
 * @param prefixName A prefix used to name the output table
 * @param pointOnSurface Whether or not the spatial join may be performed on pointOnSurfaceTypes of spatial join that may be used (default false):
 *          --> True: polygons from the first table are converted to points before to be spatially join with polygons from the second table
 *          --> False: polygons from the first table are directly spatially joined with polygons from the second table
 * @param nbRelations If 'pointOnSurface' is False, number of relations that one polygon in Table 2 may have with
 * polygons from Table 1 (e.g. if nbRelations = 1 for buildings and RSU, the buildings can have only one RSU as relation).
 * The selection of which polygon(s) need to be conserved is based on shared polygons area. By default, this parameter
 * has no value and thus all relations are conserved
 *
 * @return outputTableName A table name containing ID from table 1, ID from table 2 and AREA shared by the two objects (if pointOnSurface = false)
 */
String spatialJoin(JdbcDataSource datasource, String sourceTable, String targetTable,
                   String idColumnTarget, boolean pointOnSurface = false, Integer nbRelations, String prefixName) throws Exception {
    def GEOMETRIC_COLUMN_SOURCE = "the_geom"
    def GEOMETRIC_COLUMN_TARGET = "the_geom"

    debug "Creating a spatial join between objects from two tables :  $sourceTable and $targetTable"

    // The name of the outputTableName is constructed (the prefix name is not added since it is already contained
    // in the inputLowerScaleTableName object
    def outputTableName = postfix "${sourceTable}_${targetTable}", "join"
    datasource.createSpatialIndex(sourceTable, "the_geom")
    datasource.createSpatialIndex(targetTable, "the_geom")

    if (pointOnSurface) {
        datasource """    DROP TABLE IF EXISTS $outputTableName;
                                CREATE TABLE $outputTableName AS SELECT a.*, b.$idColumnTarget 
                                        FROM $sourceTable a, $targetTable b 
                                        WHERE   ST_POINTONSURFACE(a.$GEOMETRIC_COLUMN_SOURCE) && b.$GEOMETRIC_COLUMN_TARGET AND 
                                                ST_INTERSECTS(ST_POINTONSURFACE(a.$GEOMETRIC_COLUMN_SOURCE), b.$GEOMETRIC_COLUMN_TARGET)""".toString()
    } else {
        if (nbRelations != null) {
            datasource """  DROP TABLE IF EXISTS $outputTableName;
                                    CREATE TABLE $outputTableName 
                                            AS SELECT   a.*, 
                                                        (SELECT b.$idColumnTarget 
                                                            FROM $targetTable b 
                                                            WHERE a.$GEOMETRIC_COLUMN_SOURCE && b.$GEOMETRIC_COLUMN_TARGET AND 
                                                                 ST_INTERSECTS(a.$GEOMETRIC_COLUMN_SOURCE, 
                                                                                            b.$GEOMETRIC_COLUMN_TARGET) 
                                                        ORDER BY ST_AREA(ST_INTERSECTION(a.$GEOMETRIC_COLUMN_SOURCE,
                                                                                         b.$GEOMETRIC_COLUMN_TARGET))
                                                        DESC LIMIT $nbRelations) AS $idColumnTarget 
                                            FROM $sourceTable a""".toString()
        } else {
            datasource """  DROP TABLE IF EXISTS $outputTableName;
                                    CREATE TABLE $outputTableName 
                                            AS SELECT   a.*, b.$idColumnTarget,
                                                        ST_AREA(ST_INTERSECTION(ST_PRECISIONREDUCER(a.$GEOMETRIC_COLUMN_SOURCE, 3), 
                                                        ST_PRECISIONREDUCER(b.$GEOMETRIC_COLUMN_TARGET,3))) AS AREA
                                            FROM    $sourceTable a, $targetTable b
                                            WHERE   a.$GEOMETRIC_COLUMN_SOURCE && b.$GEOMETRIC_COLUMN_TARGET AND 
                                                    ST_INTERSECTS(a.$GEOMETRIC_COLUMN_SOURCE, b.$GEOMETRIC_COLUMN_TARGET);""".toString()
        }
    }
    debug "The spatial join have been performed between :  $sourceTable and $targetTable"

    return outputTableName
}

/**
 * This process is used to generate a continuous cartesian grid
 * on which indicators have to be aggregated.
 *
 * @param geometry A geometry that defines either Point, Line or Polygon
 * @param deltaX The horizontal spatial step of a cell in meter
 * @param deltaY The vertical spatial step of a cell in meter
 * @param tableName A Table that contains the geometry of the grid
 * @param datasource A connexion to a database (H2GIS, POSTGIS, ...) where are stored the input Table and in which
 *        the resulting database will be stored
 * @param rowCol true if deltaX and deltaY are the number of columns and rows instead of the cell size
 * @param prefixName a prefix for the output table name
 * @param angle rotation of the grid in degrees (counter-clockwise, around the centre of the envelope
 *        of the input geometry once rotated). Default 0, no rotation
 * @return The name of the created table
 *
 * @author Emmanuel Renault, CNRS, 2020
 * */
String createGrid(JdbcDataSource datasource, Geometry geometry, double deltaX,
                  double deltaY, boolean rowCol = false, String prefixName = "", double angle = 0) throws Exception {
    if (rowCol) {
        if (!deltaX || !deltaY || deltaX < 1 || deltaY < 1) {
            throw new IllegalArgumentException("Invalid grid size padding. Must be greater or equal than 1")
        }
    } else {
        if (!deltaX || !deltaY || deltaX <= 0 || deltaY <= 0) {
            throw new IllegalArgumentException("Invalid grid size padding. Must be greater than 0")
        }
    }
    if (!geometry) {
        throw new IllegalArgumentException("The envelope is null or empty. Cannot compute the grid")
    }
    if (Double.isNaN(angle) || Double.isInfinite(angle)) {
        throw new IllegalArgumentException("The grid angle must be a finite value expressed in degrees")
    }
    //H2GIS expects the angle in radians
    double angleRad = Math.toRadians(Math.IEEEremainder(angle, 360d))

    //A rotated grid must use the convexhull
    if (angleRad != 0 && geometry.getNumPoints() > 5) {
        int geometrySrid = geometry.getSRID()
        geometry = geometry.convexHull()
        geometry.setSRID(geometrySrid)
    }

    def BASENAME = "grid"
    def outputTableName = prefix prefixName, BASENAME
    datasource "DROP TABLE IF EXISTS $outputTableName;"

    if (datasource instanceof H2GIS) {
        debug "Creating grid with H2GIS"
        datasource """
                           CREATE TABLE $outputTableName AS SELECT the_geom, id as id_grid,ID_COL, ID_ROW FROM 
                           ST_MakeGrid(st_geomfromtext('$geometry',${geometry.getSRID()}), $deltaX, $deltaY, false, $rowCol, $angleRad);
                           """.toString()
    } else if (datasource instanceof POSTGIS) {
        debug "Creating grid with POSTGIS"
        PreparedStatement preparedStatement = null
        Connection outputConnection = datasource.getConnection()
        try {
            def createTable = "CREATE TABLE $outputTableName(THE_GEOM GEOMETRY(POLYGON), ID_GRID INT, ID_COL INT, ID_ROW INT);"
            def insertTable = "INSERT INTO $outputTableName VALUES (?, ?, ?, ?);"
            datasource.execute(createTable.toString())
            preparedStatement = outputConnection.prepareStatement(insertTable.toString())
            def result = ST_MakeGrid.createGrid(outputConnection, ValueGeometry.getFromGeometry(geometry), deltaX, deltaY, false, rowCol, ValueDouble.get(angleRad))
            long batch_size = 0
            int batchSize = 1000

            while (result.next()) {
                preparedStatement.setObject(1, result.getObject(1))
                preparedStatement.setObject(2, result.getInt(2))
                preparedStatement.setObject(3, result.getInt(3))
                preparedStatement.setObject(4, result.getInt(4))
                preparedStatement.addBatch()
                batch_size++
                if (batch_size >= batchSize) {
                    preparedStatement.executeBatch()
                    preparedStatement.clearBatch()
                    batch_size = 0;
                }
            }
            if (batch_size > 0) {
                preparedStatement.executeBatch()
            }
        } catch (SQLException e) {
            throw new SQLException("Cannot create the grid with the parameters.", e)
        } finally {
            if (preparedStatement != null) {
                preparedStatement.close()
            }
        }
    }
    debug "The table $outputTableName has been created"
    return outputTableName
}


/**
 * This method allows to compute a sprawl areas layer from a regular grid that
 * contains the fraction area of each LCZ type for each cell.
 *
 * A sprawl geometry represents a continous areas of urban LCZs (1 to 10 plus 105)
 * It is important to note that pixels that do not have at least 1 urban neighbor are not kept.
 * @param datasource connexion to the database
 * @param grid_indicators a grid that contains the LCZ fractions
 * @param distance value to erode (delete) small sprawl areas
 * @author Erwan Bocher (CNRS)
 */
String computeSprawlAreas(JdbcDataSource datasource, String grid_indicators,
                          float distance = 50) throws Exception {
    //We must compute the grid
    if (!grid_indicators) {
        throw new IllegalArgumentException("No grid_indicators table to compute the sprawl areas layer")
    }
    if (distance < 0) {
        throw new IllegalArgumentException("Please set a distance greater or equal than 0")
    }
    if (datasource.getRowCount(grid_indicators) == 0) {
        throw new IllegalArgumentException("No grid cells to compute the sprawl areas layer")
    }
    def gridCols = datasource.getColumnNames(grid_indicators)
    if (gridCols.contains("LCZ_PRIMARY")) {
        def outputTableName = postfix("sprawl_areas")
        if (distance == 0) {
            datasource.execute("""DROP TABLE IF EXISTS $outputTableName;
        create table $outputTableName as 
        select  CAST((row_number() over()) as Integer) as id, st_removeholes(the_geom) as the_geom from ST_EXPLODE('(
        select st_union(st_accum(the_geom)) as the_geom from
        $grid_indicators where  LCZ_PRIMARY NOT IN (101, 102,103,104,106, 107))') WHERE  the_geom is not null or st_isempty(the_geom) = false""".toString())
            return outputTableName
        } else {
            def tmp_sprawl = postfix("sprawl_tmp")
            datasource.execute("""
            DROP TABLE IF EXISTS  $tmp_sprawl, $outputTableName;
            create table $tmp_sprawl as 
            select  CAST((row_number() over()) as Integer) as id, st_removeholes(the_geom) as the_geom from ST_EXPLODE('(
            select st_union(st_accum(the_geom)) as the_geom from
            $grid_indicators where 
            LCZ_PRIMARY NOT IN (101, 102,103,104,106, 107))') 
            where st_area(st_buffer(the_geom, -$distance,2)) > 1""".toString())

            datasource.execute("""CREATE TABLE $outputTableName as SELECT CAST((row_number() over()) as Integer) as id, 
            the_geom FROM
            ST_EXPLODE('(
            SELECT 
            st_removeholes(st_buffer(st_union(st_accum(st_buffer(st_removeholes(the_geom),$distance, ''quad_segs=2 endcap=flat
                     join=mitre mitre_limit=2''))),
                     -$distance, ''quad_segs=2 endcap=flat join=mitre mitre_limit=2'')) as the_geom  
            FROM ST_EXPLODE(''$tmp_sprawl'') )') where (the_geom is not null or
            st_isempty(the_geom) = false) and st_area(st_buffer(the_geom, -$distance,2)) >${distance * distance};
            DROP TABLE IF EXISTS $tmp_sprawl;
            """)
            return outputTableName
        }
    }
    throw new IllegalArgumentException("No LCZ_PRIMARY column to compute the sprawl areas layer")
}

/**
 * This method is used to compute the difference between an input layer of polygons and the bounding box
 * of the input layer.
 * @param input_polygons a layer that contains polygons
 * @author Erwan Bocher (CNRS)
 */
String inversePolygonsLayer(JdbcDataSource datasource, String input_polygons) throws Exception {
    def outputTableName = postfix("inverse_geometries")
    def tmp_extent = postfix("tmp_extent")
    datasource.execute("""DROP TABLE IF EXISTS $tmp_extent, $outputTableName;
    CREATE TABLE $tmp_extent as SELECT ST_EXTENT(THE_GEOM) as the_geom FROM $input_polygons;
    CREATE TABLE $outputTableName as
    SELECT CAST((row_number() over()) as Integer) as id, the_geom
    FROM
    ST_EXPLODE('(
        select st_difference(a.the_geom, st_accum(b.the_geom)) as the_geom from $tmp_extent as a, $input_polygons
        as b where st_dimension(b.the_geom)=2)') where st_isempty(the_geom) = false or the_geom is not null;        
    DROP TABLE IF EXISTS $tmp_extent;
    """.toString())
    return outputTableName
}

/**
 * This method is used to compute the difference between an input layer of polygons and the bounding box
 * of the input layer.
 * @param input_polygons a layer that contains polygons
 * @param polygons_to_remove the polygons to remove in the input_polygons table
 * @author Erwan Bocher (CNRS)
 */
String inversePolygonsLayer(JdbcDataSource datasource, String input_polygons, String polygons_to_remove) throws Exception {
    def outputTableName = postfix("inverse_geometries")
    datasource.createSpatialIndex(input_polygons)
    datasource.createSpatialIndex(polygons_to_remove)
    datasource.execute("""DROP TABLE IF EXISTS $outputTableName;
    CREATE TABLE $outputTableName as
    SELECT CAST((row_number() over()) as Integer) as id, the_geom
    FROM
    ST_EXPLODE('(
        select st_difference(a.the_geom, st_accum(b.the_geom)) as the_geom from $input_polygons as a, $polygons_to_remove
        as b where a.the_geom && b.the_geom and st_intersects(a.the_geom, st_pointonsurface(b.the_geom)) group by a.the_geom)')
    where the_geom is not null or st_isempty(the_geom) = false;   
    """.toString())
    return outputTableName
}

/**
 * This methods allows to extract the cool area geometries inside a set of geometries,
 * defined in a polygon mask table
 * A cool area is a continous geometry defined by the LCZ 101, 102, 103,104, 106 and 107.
 *
 *
 * @author Erwan Bocher (CNRS)
 */
String extractCoolAreas(JdbcDataSource datasource, String grid_indicators, String polygons_mask,
                        float distance = 50) throws Exception {
    if (!grid_indicators || !polygons_mask) {
        throw new IllegalArgumentException("No grid_indicators table to extract the cool areas layer")
    }
    def gridCols = datasource.getColumnNames(grid_indicators)
    if (gridCols.contains("LCZ_PRIMARY")) {
        datasource.createSpatialIndex(polygons_mask)
        datasource.createSpatialIndex(grid_indicators)
        def outputTableName = postfix("cool_areas")
        datasource.execute("""
        DROP TABLE IF EXISTS $outputTableName;
        CREATE TABLE $outputTableName as SELECT CAST((row_number() over()) as Integer) as id,  the_geom FROM ST_EXPLODE('(
        SELECT ST_UNION(ST_ACCUM(a.THE_GEOM)) AS THE_GEOM FROM $grid_indicators as a, $polygons_mask as b
        where 
         a.LCZ_PRIMARY in (101, 102, 103,104, 106, 107) and
         a.the_geom && b.the_geom and st_intersects(st_pointonsurface(a.the_geom), b.the_geom))') ${distance > 0 ?
                " where (the_geom is not null or st_isempty(the_geom) = false) and st_area(st_buffer(the_geom, -$distance,2)) >${distance * distance}" : ""
        };
        """.toString())
        return outputTableName
    }
    throw new IllegalArgumentException("No LCZ_PRIMARY column to extract the cool areas")
}


/**
 * This process is used to remove the long (or strange shapes) spatial units
 * using a grid partitioning approach.
 * Note that water tables are not modified
 *
 * @param datasource A connection to a database
 * @param rsuToModify The input spatial units table having the strange shapes
 * @param water The water table (water RSU being not modified)
 * @param zone The zone table
 * @param area TSU less or equals than area are removed
 * @param grid_size size of the grid use to redistribute the narrow RSU
 * @param prefixName A prefix used to name the output table
 * @return A database table name and the name of the column ID
 */
String removeNarrowRSU(JdbcDataSource datasource, String rsuToModify, String water, String zone,
                       area, int grid_size =100, String prefixName) throws Exception {
    def COLUMN_ID_NAME = "id_rsu"
    def BASE_NAME = "rsu_without_long"

    if (!grid_size || grid_size  < 1 ) {
        throw new IllegalArgumentException("Invalid grid size padding. Must be greater or equal than 1")
    }

    debug "Removing strange rsu shapes"

    // Tolerance used to remove holes and spikes created by ST_UNION:
    def CLEAN_TOLERANCE = 0.01
    // Maximum distance between a wrong shape and a correct one to merge them
    def SNAP_TOLERANCE = 0.01

    // Name of intermediate tables
    def RSU_NO_WATER = postfix("RSU_NO_WATER")
    def RSU_WATER = postfix("RSU_WATER")
    def GRID = postfix("GRID")
    def RSU_SHAPE = postfix("RSU_SHAPE")
    def RSU_WRONG_SHAPE = postfix("RSU_WRONG_SHAPE")
    def RSU_CORRECT_SHAPE = postfix("RSU_CORRECT_SHAPE")
    def RSU_SPLITTED = postfix("RSU_SPLITTED")
    def RSU_SPLIT_SHAPE = postfix("RSU_SPLIT_SHAPE")
    def RSU_SPLIT_WRONG_SHAPE = postfix("RSU_SPLIT_WRONG_SHAPE")
    def RSU_SPLIT_CORRECT_SHAPE = postfix("RSU_SPLIT_CORRECT_SHAPE")
    def RSU_SPLIT_WRONG_TOUCH = postfix("RSU_SPLIT_WRONG_TOUCH")
    def RSU_SPLIT_WRONG_NOTOUCH = postfix("RSU_SPLIT_WRONG_NOTOUCH")
    def RSU_SPLIT_CORRECT_UNION = postfix("RSU_SPLIT_CORRECT_UNION")
    def RSU_ALL_CORRECTS = postfix("RSU_ALL_CORRECTS")
    def RSU_WRONG_CORRECT_REL = postfix("RSU_WRONG_CORRECT_REL")
    def RSU_CORRECT_ALL = postfix("RSU_CORRECT_ALL")
    def RSU_SPLIT_WRONG_REMAINING = postfix("RSU_SPLIT_WRONG_REMAINING")
    def RSU_WRONG_CORRECT_REL2 = postfix("RSU_WRONG_CORRECT_REL2")

    // The name of the outputTableName is constructed
    def outputTableName = prefix prefixName, BASE_NAME

    if (!rsuToModify) {
        throw new IllegalArgumentException("The input data to remove strange rsu shapes cannot be null or empty")
    }
    if (zone) {
        // 1. PREPARE INPUT DATA
        String tempoPrefix = "remove_wrong_shape"
        // Calculate water fraction
        def smallestCommun = Geoindicators.RsuIndicators.smallestCommunGeometry(datasource,
                rsuToModify, COLUMN_ID_NAME, "", "", water,
                "", "", "",tempoPrefix)

        String surface_fractions = Geoindicators.RsuIndicators.surfaceFractions(datasource,
                rsuToModify, COLUMN_ID_NAME, smallestCommun,
                [:], ["water_permanent", "water_intermittent"], tempoPrefix)

        // Identify non-water RSU
        datasource.createIndex(surface_fractions, COLUMN_ID_NAME)
        datasource.execute """
            DROP TABLE IF EXISTS $RSU_NO_WATER;
            CREATE TABLE $RSU_NO_WATER
                AS SELECT a.$COLUMN_ID_NAME, a.THE_GEOM
                FROM $rsuToModify a
                LEFT JOIN (SELECT DISTINCT $COLUMN_ID_NAME FROM $surface_fractions
                           WHERE WATER_PERMANENT_FRACTION >= 0.99) w
                ON a.$COLUMN_ID_NAME = w.$COLUMN_ID_NAME
                WHERE w.$COLUMN_ID_NAME IS NULL;"""

        // If no land RSU, use rsu water as output
        if(datasource.getRowCount(RSU_NO_WATER) == 0){
            datasource.execute """
                DROP TABLE IF EXISTS $outputTableName;
                ALTER TABLE $rsuToModify RENAME TO $outputTableName;
                """
        }
        else{
            // Identify water RSU
            // Only the joined (right) table needs an index
            datasource.createIndex(RSU_NO_WATER, COLUMN_ID_NAME)
            datasource.execute """
            DROP TABLE IF EXISTS $RSU_WATER;
            CREATE TABLE $RSU_WATER
                AS SELECT a.$COLUMN_ID_NAME, a.THE_GEOM
                FROM $rsuToModify a
                LEFT JOIN $RSU_NO_WATER b
                ON a.$COLUMN_ID_NAME = b.$COLUMN_ID_NAME
                WHERE b.$COLUMN_ID_NAME IS NULL;"""

            // Create a square grid
            datasource.execute """
            DROP TABLE IF EXISTS $GRID;
            CREATE TABLE $GRID
                AS SELECT ID, THE_GEOM AS THE_GEOM
                FROM ST_MAKEGRID('$RSU_NO_WATER', $grid_size, $grid_size);"""

            // 2. IDENTIFY THE WRONG RSU GEOMETRIES
            // Calculate some shape indicators
            datasource.execute """
            DROP TABLE IF EXISTS $RSU_SHAPE;
            CREATE TABLE $RSU_SHAPE
                AS SELECT 	$COLUMN_ID_NAME, THE_GEOM, ST_AREA(THE_GEOM) AS AREA,
                            (ST_AREA(THE_GEOM) / ST_PERIMETER(THE_GEOM)) / (SQRT(ST_AREA(THE_GEOM) / PI())/2) AS SHAPE_CIRCLE_RATIO,
                            ST_AREA(THE_GEOM) / ST_AREA(ST_MINIMUMRECTANGLE(THE_GEOM)) AS SHAPE_RECTANGLE_RATIO
                FROM $RSU_NO_WATER;"""

            // Identify long RSU
            datasource.execute """
            DROP TABLE IF EXISTS $RSU_WRONG_SHAPE;
            CREATE TABLE $RSU_WRONG_SHAPE
                AS SELECT $COLUMN_ID_NAME, THE_GEOM
                FROM $RSU_SHAPE
                WHERE SHAPE_RECTANGLE_RATIO < 0.4;"""

            // Identify correct RSU
            datasource.createIndex(RSU_WRONG_SHAPE, COLUMN_ID_NAME)
            datasource.execute """
            DROP TABLE IF EXISTS $RSU_CORRECT_SHAPE;
            CREATE TABLE $RSU_CORRECT_SHAPE
                AS SELECT a.$COLUMN_ID_NAME, a.THE_GEOM
                FROM $RSU_SHAPE a
                LEFT JOIN $RSU_WRONG_SHAPE b
                ON a.$COLUMN_ID_NAME = b.$COLUMN_ID_NAME
                WHERE b.$COLUMN_ID_NAME IS NULL;"""

            // 3. SPLIT THE WRONG GEOMETRIES AND IDENTIFY WRONG SHAPES
            // Split the geometries
            datasource.createSpatialIndex(RSU_WRONG_SHAPE, "THE_GEOM")
            datasource.createSpatialIndex(GRID, "THE_GEOM")
            datasource.execute """
            DROP TABLE IF EXISTS $RSU_SPLITTED;
            CREATE TABLE $RSU_SPLITTED
            AS SELECT $COLUMN_ID_NAME,
            CAST((row_number() over()) as Integer) AS ID_GRID,
                    THE_GEOM
            FROM ST_EXPLODE('(SELECT 	a.$COLUMN_ID_NAME,
                                        st_CLIP(a.THE_GEOM, st_accum(b.the_GEOM)) AS THE_GEOM
                            FROM $RSU_WRONG_SHAPE a, $GRID b
                            WHERE a.THE_GEOM && b.THE_GEOM AND ST_INTERSECTS(a.THE_GEOM, b.THE_GEOM)
                            GROUP BY a.$COLUMN_ID_NAME)');"""

            // Calculates the shape indicator
            datasource.execute """
            DROP TABLE IF EXISTS $RSU_SPLIT_SHAPE;
            CREATE TABLE $RSU_SPLIT_SHAPE
                AS SELECT 	$COLUMN_ID_NAME,
                            ID_GRID,
                            THE_GEOM,
                            (ST_AREA(THE_GEOM) / ST_PERIMETER(THE_GEOM)) / (SQRT(ST_AREA(THE_GEOM) / PI())/2) AS SHAPE_CIRCLE_RATIO,
                            ST_AREA(THE_GEOM) / ST_AREA(ST_MINIMUMRECTANGLE(THE_GEOM)) AS SHAPE_RECTANGLE_RATIO
                FROM $RSU_SPLITTED;"""

            // Identify wrong shapes
            datasource.execute """
            DROP TABLE IF EXISTS $RSU_SPLIT_WRONG_SHAPE;
            CREATE TABLE $RSU_SPLIT_WRONG_SHAPE
                AS SELECT $COLUMN_ID_NAME, ID_GRID, THE_GEOM
                FROM $RSU_SPLIT_SHAPE
                WHERE SHAPE_CIRCLE_RATIO < 0.8;"""

            // Identify correct RSU
            // ID_GRID is unique (row_number), so an index on ID_GRID is enough for the join
            datasource.createIndex(RSU_SPLIT_WRONG_SHAPE, "ID_GRID")
            datasource.execute """
            DROP TABLE IF EXISTS $RSU_SPLIT_CORRECT_SHAPE;
            CREATE TABLE $RSU_SPLIT_CORRECT_SHAPE
                AS SELECT $COLUMN_ID_NAME, EXPLOD_ID, THE_GEOM
                FROM ST_EXPLODE('(SELECT a.$COLUMN_ID_NAME, ST_UNION(ST_ACCUM(a.THE_GEOM)) AS THE_GEOM
                                  FROM $RSU_SPLIT_SHAPE a
                                  LEFT JOIN $RSU_SPLIT_WRONG_SHAPE b
                                  ON a.$COLUMN_ID_NAME = b.$COLUMN_ID_NAME AND a.ID_GRID = b.ID_GRID
                                  WHERE b.$COLUMN_ID_NAME IS NULL AND b.ID_GRID IS NULL
                                  GROUP BY a.$COLUMN_ID_NAME)');"""

            // 4. GATHER SPLITTED CORRECT SHAPES AND SURROUNDING ONES
            // Identify wrong shapes that touche correct ones and calculate length of intersection
            datasource.createSpatialIndex(RSU_SPLIT_CORRECT_SHAPE, "THE_GEOM")
            datasource.createSpatialIndex(RSU_SPLIT_WRONG_SHAPE, "THE_GEOM")
            datasource.createIndex(RSU_SPLIT_CORRECT_SHAPE, COLUMN_ID_NAME)
            datasource.execute """
            DROP TABLE IF EXISTS $RSU_SPLIT_WRONG_TOUCH;
            CREATE TABLE $RSU_SPLIT_WRONG_TOUCH
                AS SELECT 	a.$COLUMN_ID_NAME,
                            a.ID_GRID,
                            b.EXPLOD_ID,
                            a.THE_GEOM,
                            ST_LENGTH(ST_INTERSECTION(a.THE_GEOM, b.THE_GEOM)) AS VAL
                FROM $RSU_SPLIT_WRONG_SHAPE a
                LEFT JOIN $RSU_SPLIT_CORRECT_SHAPE b
                ON a.$COLUMN_ID_NAME = b.$COLUMN_ID_NAME
                WHERE a.THE_GEOM && b.THE_GEOM AND ST_INTERSECTS(a.THE_GEOM, b.THE_GEOM)
                AND b.EXPLOD_ID IS NOT NULL;"""

            // Identify wrong shapes that do not touch correct ones
            datasource.createIndex(RSU_SPLIT_WRONG_TOUCH, "ID_GRID")
            datasource.execute """
            DROP TABLE IF EXISTS $RSU_SPLIT_WRONG_NOTOUCH;
            CREATE TABLE $RSU_SPLIT_WRONG_NOTOUCH
                AS SELECT a.$COLUMN_ID_NAME, a.ID_GRID, a.THE_GEOM
                FROM $RSU_SPLIT_WRONG_SHAPE a
                LEFT JOIN $RSU_SPLIT_WRONG_TOUCH b
                ON a.$COLUMN_ID_NAME = b.$COLUMN_ID_NAME AND a.ID_GRID = b.ID_GRID
                WHERE b.$COLUMN_ID_NAME IS NULL AND b.ID_GRID IS NULL;"""

            // Union correct shapes with wrong shapes that touch them.
            // Each wrong shape is merged with ONE correct part only (longest shared border),
            // ties being broken by EXPLOD_ID, to avoid overlaps.
            datasource.execute """
            DROP TABLE IF EXISTS $RSU_SPLIT_CORRECT_UNION;
            CREATE TABLE $RSU_SPLIT_CORRECT_UNION
                AS SELECT $COLUMN_ID_NAME, EXPLOD_ID, ST_UNION(ST_ACCUM(THE_GEOM)) AS THE_GEOM
                FROM    (SELECT $COLUMN_ID_NAME, THE_GEOM, EXPLOD_ID
                        FROM    (SELECT a.$COLUMN_ID_NAME, a.THE_GEOM, a.EXPLOD_ID,
                                        ROW_NUMBER() OVER (PARTITION BY a.$COLUMN_ID_NAME, a.ID_GRID
                                                           ORDER BY a.VAL DESC, a.EXPLOD_ID) AS RK
                                FROM $RSU_SPLIT_WRONG_TOUCH a)
                        WHERE RK = 1
                        UNION ALL
                        SELECT $COLUMN_ID_NAME, THE_GEOM, EXPLOD_ID
                        FROM $RSU_SPLIT_CORRECT_SHAPE
                        )
                GROUP BY $COLUMN_ID_NAME, EXPLOD_ID;"""

            // Union correct shape RSU and splitted RSU that has correct shape.
            // The geometries are cleaned
            datasource.execute """
            DROP TABLE IF EXISTS $RSU_ALL_CORRECTS;
            CREATE TABLE $RSU_ALL_CORRECTS
            AS SELECT 	CAST((row_number() over()) as Integer) AS $COLUMN_ID_NAME,
                    ST_BUFFER(ST_BUFFER(ST_BUFFER(ST_BUFFER(THE_GEOM, $CLEAN_TOLERANCE, 'join=mitre'),
                              -$CLEAN_TOLERANCE, 'join=mitre'), -$CLEAN_TOLERANCE, 'join=mitre'), $CLEAN_TOLERANCE, 'join=mitre') AS THE_GEOM
            FROM (SELECT $COLUMN_ID_NAME, THE_GEOM
                    FROM $RSU_CORRECT_SHAPE
                    UNION ALL
                    SELECT $COLUMN_ID_NAME, THE_GEOM
                    FROM $RSU_SPLIT_CORRECT_UNION);"""

            // 5. ITERATIVELY MERGE REMAINING WRONG SHAPES TO ADJACENT CORRECT SHAPE RSU
            def remove_all_wrong = datasource.getTable(RSU_SPLIT_WRONG_NOTOUCH).isEmpty()
            while(!remove_all_wrong){
                // RSU_ALL_CORRECTS and RSU_SPLIT_WRONG_NOTOUCH are new tables at each iteration
                // (created before the loop, then renamed from RSU_CORRECT_ALL / RSU_SPLIT_WRONG_REMAINING),
                // so their indexes are created once per iteration, here.
                datasource.createSpatialIndex(RSU_ALL_CORRECTS, "THE_GEOM")
                datasource.createIndex(RSU_ALL_CORRECTS, COLUMN_ID_NAME)
                datasource.createSpatialIndex(RSU_SPLIT_WRONG_NOTOUCH, "THE_GEOM")

                // Identify all correct shape RSU close to the wrong shape ones (less than SNAP_TOLERANCE).
                // ST_DWITHIN is used instead of ST_INTERSECTS : two geometries can share a side
                // without intersecting because of the floating point precision.
                // VAL estimates the length of the shared side : area of the correct RSU covered by the
                // wrong shape buffered with SNAP_TOLERANCE, divided by SNAP_TOLERANCE
                datasource.execute """
            DROP TABLE IF EXISTS $RSU_WRONG_CORRECT_REL;
            CREATE TABLE $RSU_WRONG_CORRECT_REL
                AS SELECT   b.$COLUMN_ID_NAME,
                            a.ID_GRID,
                            a.THE_GEOM,
                            ST_AREA(ST_INTERSECTION(ST_BUFFER(a.THE_GEOM, $SNAP_TOLERANCE), b.THE_GEOM)) / $SNAP_TOLERANCE AS VAL
                FROM $RSU_SPLIT_WRONG_NOTOUCH a, $RSU_ALL_CORRECTS b
                WHERE a.THE_GEOM && ST_EXPAND(b.THE_GEOM, $SNAP_TOLERANCE)
                AND ST_DWITHIN(a.THE_GEOM, b.THE_GEOM, $SNAP_TOLERANCE);"""

                // Keep, for each wrong shape, ONE correct RSU only: the one having the longest shared side
                // (ties broken by id, to avoid merging the same shape in several RSU)
                datasource.execute """
            DROP TABLE IF EXISTS $RSU_WRONG_CORRECT_REL2;
            CREATE TABLE $RSU_WRONG_CORRECT_REL2
                AS SELECT $COLUMN_ID_NAME, ID_GRID, THE_GEOM
                FROM (SELECT $COLUMN_ID_NAME, ID_GRID, THE_GEOM,
                             ROW_NUMBER() OVER (PARTITION BY ID_GRID ORDER BY VAL DESC, $COLUMN_ID_NAME) AS RK
                      FROM $RSU_WRONG_CORRECT_REL)
                WHERE RK = 1;"""

                // Union the wrong shapes with their correct RSU.
                // Only the RSU receiving a wrong shape are recomputed (union + cleaning),
                // the other ones are copied as they are.
                // The cleaning (positive buffer first) closes the micro gaps between the merged geometries
                datasource.createIndex(RSU_WRONG_CORRECT_REL2, COLUMN_ID_NAME)
                datasource.execute """
            DROP TABLE IF EXISTS $RSU_CORRECT_ALL;
            CREATE TABLE $RSU_CORRECT_ALL
                AS SELECT $COLUMN_ID_NAME,
                          ST_BUFFER(ST_BUFFER(ST_BUFFER(ST_BUFFER(ST_UNION(ST_ACCUM(ST_BUFFER(THE_GEOM, 0))), $CLEAN_TOLERANCE, 'join=mitre'),
                              -$CLEAN_TOLERANCE, 'join=mitre'), -$CLEAN_TOLERANCE, 'join=mitre'), $CLEAN_TOLERANCE, 'join=mitre') AS THE_GEOM
                FROM (  SELECT $COLUMN_ID_NAME, THE_GEOM
                        FROM $RSU_WRONG_CORRECT_REL2
                        UNION ALL
                        SELECT a.$COLUMN_ID_NAME, a.THE_GEOM
                        FROM $RSU_ALL_CORRECTS a
                        WHERE EXISTS (SELECT 1 FROM $RSU_WRONG_CORRECT_REL2 w WHERE w.$COLUMN_ID_NAME = a.$COLUMN_ID_NAME))
                GROUP BY $COLUMN_ID_NAME
                UNION ALL
                SELECT a.$COLUMN_ID_NAME, a.THE_GEOM
                FROM $RSU_ALL_CORRECTS a
                WHERE NOT EXISTS (SELECT 1 FROM $RSU_WRONG_CORRECT_REL2 w WHERE w.$COLUMN_ID_NAME = a.$COLUMN_ID_NAME);"""

                // Identify wrong shapes that have not been yet merged with correct ones.
                // Only the shapes really merged (RSU_WRONG_CORRECT_REL2) are removed, otherwise they would be lost
                // ID_GRID is unique, so an index on the joined table's ID_GRID is enough
                datasource.createIndex(RSU_WRONG_CORRECT_REL2, "ID_GRID")
                datasource.execute """
            DROP TABLE IF EXISTS $RSU_SPLIT_WRONG_REMAINING;
            CREATE TABLE $RSU_SPLIT_WRONG_REMAINING
                AS SELECT a.$COLUMN_ID_NAME, a.ID_GRID, a.THE_GEOM
                FROM $RSU_SPLIT_WRONG_NOTOUCH a
                LEFT JOIN $RSU_WRONG_CORRECT_REL2 b
                ON a.ID_GRID = b.ID_GRID
                WHERE b.ID_GRID IS NULL;"""

                // Test whether the number of geometries have decrease. If not, it means some wrong shape geometries are islands
                // and do not touch other correct land shapes. So they have to be union and merged and that's it
                if(datasource.getTable(RSU_SPLIT_WRONG_NOTOUCH).size() == datasource.getTable(RSU_SPLIT_WRONG_REMAINING).size()){
                    datasource.execute """
                    DROP TABLE IF EXISTS $RSU_ALL_CORRECTS;
                    CREATE TABLE $RSU_ALL_CORRECTS
                        AS SELECT $COLUMN_ID_NAME,
                                  ST_BUFFER(ST_BUFFER(ST_BUFFER(ST_BUFFER(ST_UNION(ST_ACCUM(ST_BUFFER(THE_GEOM, 0))), $CLEAN_TOLERANCE, 'join=mitre'),
                              -$CLEAN_TOLERANCE, 'join=mitre'), -$CLEAN_TOLERANCE, 'join=mitre'), $CLEAN_TOLERANCE, 'join=mitre') AS THE_GEOM
                        FROM $RSU_SPLIT_WRONG_REMAINING
                        GROUP BY $COLUMN_ID_NAME
                        UNION ALL
                        SELECT $COLUMN_ID_NAME, THE_GEOM
                        FROM $RSU_CORRECT_ALL;"""
                    remove_all_wrong = true
                }
                else{
                    // Rename tables to make the iterative process work
                    datasource.execute """DROP TABLE IF EXISTS $RSU_SPLIT_WRONG_NOTOUCH;
                                        ALTER TABLE $RSU_SPLIT_WRONG_REMAINING RENAME TO $RSU_SPLIT_WRONG_NOTOUCH;"""
                    datasource.execute """DROP TABLE IF EXISTS $RSU_ALL_CORRECTS;
                                        ALTER TABLE $RSU_CORRECT_ALL RENAME TO $RSU_ALL_CORRECTS;"""

                    // Verify that all there is no remaining wrong shapes
                    remove_all_wrong = datasource.getTable(RSU_SPLIT_WRONG_NOTOUCH).isEmpty()
                }
            }

            // Geometries are already cleaned. The ids are renumbered because water RSU and
            // isolated islands keep their original id, which may collide with the renumbered ones.
            datasource.execute """
            DROP TABLE IF EXISTS $outputTableName;
            CREATE TABLE $outputTableName
                AS SELECT CAST((row_number() over()) as Integer) AS $COLUMN_ID_NAME, THE_GEOM
                FROM (SELECT THE_GEOM
                      FROM $RSU_ALL_CORRECTS
                      WHERE NOT ST_ISEMPTY(THE_GEOM) AND ST_AREA(THE_GEOM) > $area
                      UNION ALL
                      SELECT THE_GEOM
                      FROM $RSU_WATER
                      WHERE ST_AREA(THE_GEOM) > $area);
            """
        }

        // Remove intermediate tables
        datasource """
                    DROP TABLE IF EXISTS $smallestCommun, $surface_fractions, $RSU_NO_WATER, $RSU_WATER, $GRID, $RSU_SHAPE,
                        $RSU_WRONG_SHAPE, $RSU_CORRECT_SHAPE, $RSU_SPLITTED, $RSU_SPLIT_SHAPE, $RSU_SPLIT_WRONG_SHAPE,
                        $RSU_SPLIT_CORRECT_SHAPE, $RSU_SPLIT_WRONG_TOUCH, $RSU_SPLIT_WRONG_NOTOUCH,
                        $RSU_SPLIT_CORRECT_UNION, $RSU_ALL_CORRECTS,
                        $RSU_WRONG_CORRECT_REL, $RSU_CORRECT_ALL, $RSU_SPLIT_WRONG_REMAINING, $RSU_WRONG_CORRECT_REL2
                    """.toString()

        // Remove tables from the cache if cache enabled
        removeCachedTableName([smallestCommun.split(tempoPrefix + "_")[1],
                               surface_fractions.split(tempoPrefix + "_")[1]])


    } else {
        throw new IllegalArgumentException("There is no zone to process")
    }
    debug "Wrong RSU shapes have been merged with other"
    return outputTableName
}

/**
 * Builds the spatial relations between two tables, e.g. between buildings and blocks,
 * buildings and RSU or buildings and grid cells.
 *
 * The result is a table that contains the identifiers of the two tables plus a column of the shared area.
 *
 * @param datasource A connexion to a database (H2GIS, PostGIS, ...) where are stored the input tables
 * @param sourceTable A first input table of geometries
 * @param idColumnSource Unique identifier for the sourceTable
 * @param targetTable A second input table of geometries
 * @param idColumnTarget Unique identifier for the targetTable
 * @param largestOverlapOnly If false (default), all the intersecting (source, target) pairs are kept (n to n).
 * If true, each source object is linked only to the target object
 *
 * @param prefixName A prefix used to name the output table
 *
 * @return outputTableName A table containing the columns idColumnSource, idColumnTarget plus a column AREA
 * (area intersected by the two objects)
 */
String buildSpatialJoin(JdbcDataSource datasource, String sourceTable, String idColumnSource,
                        String targetTable, String idColumnTarget,
                        boolean largestOverlapOnly = false, String prefixName) throws Exception {
    def GEOMETRIC_COLUMN_SOURCE = "the_geom"
    def GEOMETRIC_COLUMN_TARGET = "the_geom"

    debug "Creating a spatial join between objects from two tables :  $sourceTable and $targetTable"

    def outputTableName = postfix "${sourceTable}_${targetTable}", "join"
    datasource.createSpatialIndex(sourceTable, GEOMETRIC_COLUMN_SOURCE)
    datasource.createSpatialIndex(targetTable, GEOMETRIC_COLUMN_TARGET)

    if (largestOverlapOnly) {
        datasource """  DROP TABLE IF EXISTS $outputTableName;
                        CREATE TABLE $outputTableName AS 
                            SELECT $idColumnSource, $idColumnTarget, AREA 
                            FROM (SELECT $idColumnSource, $idColumnTarget, AREA,
                                         ROW_NUMBER() OVER (PARTITION BY $idColumnSource 
                                                            ORDER BY AREA DESC, $idColumnTarget) AS RANK_AREA
                                  FROM (SELECT a.$idColumnSource, b.$idColumnTarget,
                                               ST_AREA(ST_INTERSECTION(a.$GEOMETRIC_COLUMN_SOURCE, 
                                                                       b.$GEOMETRIC_COLUMN_TARGET)) AS AREA
                                        FROM $sourceTable a, $targetTable b
                                        WHERE a.$GEOMETRIC_COLUMN_SOURCE && b.$GEOMETRIC_COLUMN_TARGET AND 
                                              ST_INTERSECTS(a.$GEOMETRIC_COLUMN_SOURCE, b.$GEOMETRIC_COLUMN_TARGET)) AS FOO
                                 ) AS RANKED
                            WHERE RANK_AREA = 1;""".toString()
    } else {
        datasource """  DROP TABLE IF EXISTS $outputTableName;
                        CREATE TABLE $outputTableName AS 
                            SELECT a.$idColumnSource, b.$idColumnTarget,
                                   ST_AREA(ST_INTERSECTION(ST_PRECISIONREDUCER(a.$GEOMETRIC_COLUMN_SOURCE, 3), 
                                                           ST_PRECISIONREDUCER(b.$GEOMETRIC_COLUMN_TARGET, 3))) AS AREA
                            FROM $sourceTable a, $targetTable b
                            WHERE a.$GEOMETRIC_COLUMN_SOURCE && b.$GEOMETRIC_COLUMN_TARGET AND 
                                  ST_INTERSECTS(a.$GEOMETRIC_COLUMN_SOURCE, b.$GEOMETRIC_COLUMN_TARGET);""".toString()
    }
    datasource.createIndex(outputTableName, idColumnSource)
    datasource.createIndex(outputTableName, idColumnTarget)

    debug "The spatial join have been performed between :  $sourceTable and $targetTable"

    return outputTableName
}


/**
 * Merge the small hole TSU into the TSU that contains them.
 *
 *
 * It is merged into its parent if the area of its maximum inscribed circle is lower than holeMaxArea,
 * and if the water covers less than holeMaxWaterFraction of its area.
 * A merged TSU takes along the TSU it contains:
 * if A is in B, B in C, and B is merged into C, then A is merged into C too.
 *
 * @param datasource A connection to a database
 * @param tsu The TSU table
 * @param water The water table..
 * @param holeMaxArea maximum inscribed circle area, default 5000
 * @param holeMaxWaterFraction max water fraction, default 0.9
 * @param prefixName A prefix used to name the output table
 * @return The name of the table with the merged TSU
 */
String mergeHoleTSU(JdbcDataSource datasource, String tsu, String water,
                    double holeMaxArea = 5000d, double holeMaxWaterFraction = 0.9d, String prefixName) throws Exception {
    if (!tsu) {
        throw new IllegalArgumentException("The TSU table cannot be null or empty")
    }
    debug "Merging the hole TSU"
    def outputTableName = prefix prefixName, "tsu_merged"
    def holes = postfix("tsu_holes")
    def holesWater = postfix("tsu_holes_water")
    def candidates = postfix("tsu_hole_candidates")
    def removed = postfix("tsu_removed")
    def merged = postfix("tsu_merged_holes")
    datasource.createIndex(tsu, "id_rsu")
    datasource.createSpatialIndex(tsu, "the_geom")

    datasource.execute("""
        DROP TABLE IF EXISTS $holes;
        CREATE TABLE $holes AS
            WITH parent_holes AS (
                SELECT id_rsu AS id_parent, the_geom
                FROM ST_EXPLODE('(SELECT id_rsu, ST_HOLES(the_geom) AS the_geom FROM $tsu)')
                WHERE NOT ST_ISEMPTY(the_geom))
            SELECT t.id_rsu, h.id_parent, t.the_geom
            FROM parent_holes h, $tsu t
            WHERE h.the_geom && t.the_geom AND ST_EQUALS(ST_REMOVEHOLES(t.the_geom), h.the_geom);
        CREATE INDEX ON $holes (id_rsu);
        CREATE SPATIAL INDEX ON $holes (the_geom);""".toString())

    datasource.execute("""DROP TABLE IF EXISTS $holesWater;
        CREATE TABLE $holesWater (id_rsu INTEGER, water_area DOUBLE PRECISION);""".toString())
    if (water && datasource.hasTable(water)) {
        datasource.createSpatialIndex(water, "the_geom")
        datasource.execute("""
            INSERT INTO $holesWater
                SELECT h.id_rsu, ST_AREA(ST_UNION(ST_ACCUM(ST_INTERSECTION(h.the_geom, w.the_geom))))
                FROM $holes h, $water w
                WHERE h.the_geom && w.the_geom AND ST_INTERSECTS(h.the_geom, w.the_geom)
                GROUP BY h.id_rsu;""".toString())
    }
    datasource.createIndex(holesWater, "id_rsu")

    datasource.execute("""
        DROP TABLE IF EXISTS $candidates;
        CREATE TABLE $candidates AS
            SELECT h.id_rsu, h.id_parent, ST_REMOVEHOLES(h.the_geom) AS the_geom
            FROM $holes h LEFT JOIN $holesWater w ON h.id_rsu = w.id_rsu
            WHERE ST_AREA(ST_MAXIMUMINSCRIBEDCIRCLE(h.the_geom)) < $holeMaxArea
            AND COALESCE(w.water_area, 0) < $holeMaxWaterFraction * ST_AREA(h.the_geom);
        CREATE SPATIAL INDEX ON $candidates (the_geom);
        DROP TABLE IF EXISTS $holes, $holesWater;""".toString())

    datasource.execute("""
        DROP TABLE IF EXISTS $removed;
        CREATE TABLE $removed AS
            SELECT DISTINCT t.id_rsu
            FROM $tsu t, $candidates c
            WHERE t.the_geom && c.the_geom AND ST_CONTAINS(c.the_geom, ST_POINTONSURFACE(t.the_geom));
        CREATE INDEX ON $removed (id_rsu);""".toString())

    datasource.execute("""
        DROP TABLE IF EXISTS $merged;
        CREATE TABLE $merged AS
            SELECT c.id_parent, ST_UNION(ST_ACCUM(c.the_geom)) AS the_geom
            FROM $candidates c LEFT JOIN $removed r ON c.id_parent = r.id_rsu
            WHERE r.id_rsu IS NULL
            GROUP BY c.id_parent;
        CREATE INDEX ON $merged (id_parent);
        DROP TABLE IF EXISTS $candidates;""".toString())

    datasource.execute("""
        DROP TABLE IF EXISTS $outputTableName;
        CREATE TABLE $outputTableName AS
            SELECT CAST((row_number() over(ORDER BY t.id_rsu)) AS INTEGER) AS id_rsu,
                   CASE WHEN m.the_geom IS NULL THEN t.the_geom ELSE ST_UNION(t.the_geom, m.the_geom) END AS the_geom
            FROM $tsu t
            LEFT JOIN $merged m ON t.id_rsu = m.id_parent
            LEFT JOIN $removed r ON t.id_rsu = r.id_rsu
            WHERE r.id_rsu IS NULL;
        DROP TABLE IF EXISTS $removed, $merged;""".toString())

    debug "Hole TSU merged"
    return outputTableName
}