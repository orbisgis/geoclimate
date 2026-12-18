package org.orbisgis.geoclimate.geoindicators

import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Disabled
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.orbisgis.data.H2GIS
import org.orbisgis.geoclimate.Geoindicators

import static org.junit.jupiter.api.Assertions.assertEquals
import static org.junit.jupiter.api.Assertions.assertThrows
import static org.junit.jupiter.api.Assertions.assertTrue
import static org.orbisgis.data.H2GIS.open

class GridIndicatorsTests {

    @TempDir
    static File folder

    private static H2GIS h2GIS

    @BeforeAll
    static void beforeAll() {
        folder = new File("/tmp")
        h2GIS = open(folder.getAbsolutePath() + File.separator + "test_db;AUTO_SERVER=TRUE")
    }

    @BeforeEach
    void beforeEach() {
    }

    @Test
    void multiscaleLCZGridTest() {
        //Data for test
        h2GIS.execute("""
        --Grid values
        DROP TABLE IF EXISTS grid;
        CREATE TABLE grid AS SELECT  * EXCEPT(ID), id as id_grid, 104 AS lcz_primary FROM 
        ST_MakeGrid('POLYGON((0 0, 9 0, 9 9, 0 0))'::GEOMETRY, 1, 1);

        --First cell lod_0
        UPDATE grid SET lcz_primary= 2 WHERE id_row = 2 AND id_col = 2;

        --Center cell lod_0
        UPDATE grid SET lcz_primary= 102 WHERE id_row = 5 AND id_col = 5;
        UPDATE grid SET lcz_primary= 2 WHERE id_row = 6 AND id_col = 4; 
        UPDATE grid SET lcz_primary= 2 WHERE id_row = 6 AND id_col = 5;
        UPDATE grid SET lcz_primary= 2 WHERE id_row = 6 AND id_col = 6; 
        UPDATE grid SET lcz_primary= 2 WHERE id_row = 5 AND id_col = 6; 

        --Last cell lod_0
        UPDATE grid SET lcz_primary= 2 WHERE id_row = 8 AND id_col = 7;
        UPDATE grid SET lcz_primary= 2 WHERE id_row = 8 AND id_col = 9; 
        UPDATE grid SET lcz_primary= 2 WHERE id_row = 7 AND id_col = 7;
        UPDATE grid SET lcz_primary= 2 WHERE id_row = 7 AND id_col = 8; 
        UPDATE grid SET lcz_primary= 2 WHERE id_row = 7 AND id_col = 9; 
        """.toString())
        String grid_scale = Geoindicators.GridIndicators.multiscaleLCZGrid(h2GIS, "grid", "id_grid", [1, 2])

        def values = h2GIS.firstRow("SELECT * EXCEPT(THE_GEOM) FROM $grid_scale  WHERE id_row = 2 AND id_col = 2 ".toString())

        def expectedValues = [ID_COL: 2, ID_ROW: 2, ID_GRID: 10, LCZ_PRIMARY: 2, LCZ_PRIMARY_N: 104, LCZ_PRIMARY_NE: 104, LCZ_PRIMARY_E: 104, LCZ_PRIMARY_SE: 104, LCZ_PRIMARY_S: 104, LCZ_PRIMARY_SW: 104, LCZ_PRIMARY_W: 104, LCZ_PRIMARY_NW: 104, LCZ_URBAN: 1, ID_ROW_LOD_1: 1, ID_COL_LOD_1: 0, LCZ_URBAN_LOD_1: 1, LCZ_NATURAL_LOD_1: 8, LCZ_PRIMARY_LOD_1: 104, LCZ_PRIMARY_N_LOD_1: 104, LCZ_PRIMARY_NE_LOD_1: 2, LCZ_PRIMARY_E_LOD_1: 104, LCZ_PRIMARY_SE_LOD_1: null, LCZ_PRIMARY_S_LOD_1: null, LCZ_PRIMARY_SW_LOD_1: null, LCZ_PRIMARY_W_LOD_1: null, LCZ_PRIMARY_NW_LOD_1: null, LCZ_URBAN_N_LOD_1: null, LCZ_URBAN_NE_LOD_1: 4, LCZ_URBAN_E_LOD_1: null, LCZ_URBAN_SE_LOD_1: null, LCZ_URBAN_S_LOD_1: null, LCZ_URBAN_SW_LOD_1: null, LCZ_URBAN_W_LOD_1: null, LCZ_URBAN_NW_LOD_1: null, ID_ROW_LOD_2: 1, ID_COL_LOD_2: 1, LCZ_URBAN_LOD_2: 10, LCZ_NATURAL_LOD_2: 71, LCZ_PRIMARY_LOD_2: 104, LCZ_PRIMARY_N_LOD_2: null, LCZ_PRIMARY_NE_LOD_2: null, LCZ_PRIMARY_E_LOD_2: null, LCZ_PRIMARY_SE_LOD_2: null, LCZ_PRIMARY_S_LOD_2: null, LCZ_PRIMARY_SW_LOD_2: null, LCZ_PRIMARY_W_LOD_2: null, LCZ_PRIMARY_NW_LOD_2: null, LCZ_URBAN_N_LOD_2: null, LCZ_URBAN_NE_LOD_2: null, LCZ_URBAN_E_LOD_2: null, LCZ_URBAN_SE_LOD_2: null, LCZ_URBAN_S_LOD_2: null, LCZ_URBAN_SW_LOD_2: null, LCZ_URBAN_W_LOD_2: null, LCZ_URBAN_NW_LOD_2: null]

        assertTrue(values == expectedValues)

        values = h2GIS.firstRow("SELECT * EXCEPT(THE_GEOM) FROM $grid_scale  WHERE id_row = 5 AND id_col = 5 ".toString())

        expectedValues = [ID_COL: 5, ID_ROW: 5, ID_GRID: 40, LCZ_PRIMARY: 102, LCZ_PRIMARY_N: 2, LCZ_PRIMARY_NE: 2, LCZ_PRIMARY_E: 2, LCZ_PRIMARY_SE: 104, LCZ_PRIMARY_S: 104, LCZ_PRIMARY_SW: 104, LCZ_PRIMARY_W: 104, LCZ_PRIMARY_NW: 2, LCZ_URBAN: 4, ID_ROW_LOD_1: 2, ID_COL_LOD_1: 1, LCZ_URBAN_LOD_1: 4, LCZ_NATURAL_LOD_1: 5, LCZ_PRIMARY_LOD_1: 2, LCZ_PRIMARY_N_LOD_1: 104, LCZ_PRIMARY_NE_LOD_1: 2, LCZ_PRIMARY_E_LOD_1: 104, LCZ_PRIMARY_SE_LOD_1: 104, LCZ_PRIMARY_S_LOD_1: 104, LCZ_PRIMARY_SW_LOD_1: 104, LCZ_PRIMARY_W_LOD_1: 104, LCZ_PRIMARY_NW_LOD_1: 104, LCZ_URBAN_N_LOD_1: null, LCZ_URBAN_NE_LOD_1: 5, LCZ_URBAN_E_LOD_1: null, LCZ_URBAN_SE_LOD_1: null, LCZ_URBAN_S_LOD_1: null, LCZ_URBAN_SW_LOD_1: 1, LCZ_URBAN_W_LOD_1: null, LCZ_URBAN_NW_LOD_1: null, ID_ROW_LOD_2: 1, ID_COL_LOD_2: 1, LCZ_URBAN_LOD_2: 10, LCZ_NATURAL_LOD_2: 71, LCZ_PRIMARY_LOD_2: 104, LCZ_PRIMARY_N_LOD_2: null, LCZ_PRIMARY_NE_LOD_2: null, LCZ_PRIMARY_E_LOD_2: null, LCZ_PRIMARY_SE_LOD_2: null, LCZ_PRIMARY_S_LOD_2: null, LCZ_PRIMARY_SW_LOD_2: null, LCZ_PRIMARY_W_LOD_2: null, LCZ_PRIMARY_NW_LOD_2: null, LCZ_URBAN_N_LOD_2: null, LCZ_URBAN_NE_LOD_2: null, LCZ_URBAN_E_LOD_2: null, LCZ_URBAN_SE_LOD_2: null, LCZ_URBAN_S_LOD_2: null, LCZ_URBAN_SW_LOD_2: null, LCZ_URBAN_W_LOD_2: null, LCZ_URBAN_NW_LOD_2: null]

        assertTrue(values == expectedValues)

        h2GIS.dropTable("grid")
    }

    @Test
    @Disabled
    void multiscaleLCZGridGeomTest() {
        String grid_indicators = h2GIS.load("/tmp/grid_indicators.geojson", true)
        List nb_levels = [1, 2, 3]
        String grid_scale = Geoindicators.GridIndicators.multiscaleLCZGrid(h2GIS, grid_indicators, "id_grid", nb_levels)
        for (int i in nb_levels) {
            def grid_lod = "grid_lod_$i"
            h2GIS.execute("""
            create index on $grid_scale(ID_ROW_LOD_${i}, ID_COL_LOD_${i});
            DROP TABLE IF EXIsTS $grid_lod;
            CREATE TABLE $grid_lod AS 
            SELECT ST_UNION(ST_ACCUM(THE_GEOM)) AS THE_GEOM, MAX(LCZ_PRIMARY_LOD_${i}) AS LCZ_PRIMARY
            from $grid_scale
            group by ID_ROW_LOD_${i}, ID_COL_LOD_${i};
            """.toString())
            h2GIS.dropTable(grid_lod)
        }
    }

    @Test
    void multiscaleLCZGridAdjacentCellsTest() {
        h2GIS.execute("""
    DROP TABLE IF EXISTS grid;
    CREATE TABLE grid (id_grid INT, id_row INT, id_col INT, lcz_primary INT);
    INSERT INTO grid VALUES (0, 1, 1, 1), (1, 1, 2, 2), (2, 1, 3, 5),
                            (3, 2, 1, 6), (4, 2, 2, 3), (5, 2, 3, 8),
                            (6, 3, 1, 9), (7, 3, 2, 105), (8, 3, 3, null);
    """)
        String grid_scale = Geoindicators.GridIndicators.multiscaleLCZGrid(h2GIS, "grid", "id_grid", [1], false)
        def columns = ["N", "NE", "E", "SE", "S", "SW", "W", "NW"].collect { "LCZ_PRIMARY_" + it }
        //The central cell. There is no LCZ in the north-east cell
        def values = h2GIS.firstRow("SELECT ${columns.join(",")} FROM $grid_scale WHERE id_grid = 4".toString())
        assertEquals([105, null, 8, 5, 2, 1, 6, 9], columns.collect { values[it] })
        //The lower left cell
        values = h2GIS.firstRow("SELECT ${columns.join(",")} FROM $grid_scale WHERE id_grid = 0".toString())
        assertEquals([6, 3, 2, null, null, null, null, null], columns.collect { values[it] })
        //The columns of the input grid are not duplicated
        assertTrue(h2GIS.getColumnNames(grid_scale).intersect(["ID_ROW", "ID_COL", "LCZ_PRIMARY", "LCZ_URBAN"]).isEmpty())
        h2GIS.dropTable("grid", grid_scale)
    }

    @Test
    void gridDistancesTest1() {
        //Data for test
        h2GIS.execute("""
        --Grid values
        DROP TABLE IF EXISTS grid, polygons;
        CREATE TABLE grid AS SELECT  *   FROM 
        ST_MakeGrid('POLYGON((0 0, 9 0, 9 9, 0 0))'::GEOMETRY, 1, 1);
        CREATE TABLE polygons AS SELECT  'POLYGON ((4 4, 6 4, 6 6, 4 6, 4 4))'::GEOMETRY AS THE_GEOM ;
        """.toString())

        String grid_distances = Geoindicators.GridIndicators.gridDistances(h2GIS, "polygons", "grid", "id")
        assertEquals(4, h2GIS.firstRow("select count(*) as count from $grid_distances where distance =0.5".toString()).count)
    }

    @Test
    void gridDistancesTest2() {
        //Data for test
        h2GIS.execute("""
        --Grid values
        DROP TABLE IF EXISTS grid, polygons;
        CREATE TABLE grid AS SELECT  *   FROM 
        ST_MakeGrid('POLYGON((0 0, 9 0, 9 9, 0 0))'::GEOMETRY, 1, 1);
        CREATE TABLE polygons AS SELECT  'POLYGON ((2 2, 6 2, 6 6, 2 6, 2 2), (3 5, 5 5, 5 3, 3 3, 3 5))'::GEOMETRY AS THE_GEOM ;
        """.toString())
        String grid_distances = Geoindicators.GridIndicators.gridDistances(h2GIS, "polygons", "grid", "id")
        assertEquals(12, h2GIS.firstRow("select count(*) as count from $grid_distances where distance =0.5".toString()).count)
    }

    @Test
    void gridDistancesToOtherPolygonsTest() {
        //The cells are selected with the polygons table and the distance is computed to the target table
        h2GIS.execute("""
        DROP TABLE IF EXISTS grid, polygons, targets;
        CREATE TABLE grid AS SELECT  *   FROM 
        ST_MakeGrid('POLYGON((0 0, 9 0, 9 9, 0 0))'::GEOMETRY, 1, 1);
        CREATE TABLE polygons AS SELECT  'POLYGON ((1 0, 9 0, 9 1, 1 1, 1 0))'::GEOMETRY AS THE_GEOM ;
        CREATE TABLE targets AS SELECT  'POLYGON ((0 0, 1 0, 1 1, 0 1, 0 0))'::GEOMETRY AS THE_GEOM ;
        """.toString())
        [true, false].each { keep_geometry ->
            String grid_distances = Geoindicators.GridIndicators.gridDistances(h2GIS, "polygons", "grid", "id", keep_geometry, "targets")
            def distances = h2GIS.rows("select distance from $grid_distances order by distance".toString()).collect { it.distance }
            assertEquals([0.5d, 1.5d, 2.5d, 3.5d, 4.5d, 5.5d, 6.5d, 7.5d], distances)
            h2GIS.dropTable(grid_distances)
        }
        h2GIS.execute("DROP TABLE IF EXISTS targets; CREATE TABLE targets (the_geom GEOMETRY)")
        assertThrows(IllegalArgumentException.class, () ->
                Geoindicators.GridIndicators.gridDistances(h2GIS, "polygons", "grid", "id", false, "targets"))
    }

    @Test
    void gridTypeProportionTest1() {
        h2GIS.execute("""
        DROP TABLE IF EXISTS grid;
        CREATE TABLE  grid as SELECT * FROM ST_MakeGrid('POLYGON((0 0, 2 0, 2 2, 0 0))'::GEOMETRY, 1, 1);
        
        DROP TABLE IF EXISTS building;
        CREATE TABLE building (THE_GEOM GEOMETRY(POLYGON, 0),ID_BUILD INT,
        HEIGHT_WALL DOUBLE PRECISION, HEIGHT_ROOF DOUBLE PRECISION,NB_LEV INT,
        "TYPE" CHARACTER VARYING,MAIN_USE CHARACTER VARYING);
        
        INSERT INTO building (THE_GEOM,ID_BUILD,HEIGHT_WALL,HEIGHT_ROOF,NB_LEV,"TYPE",MAIN_USE) VALUES
        ('POLYGON ((0.01794118 1.04156863, 0.01794118 1.96127451, 0.96622549 1.96127451, 0.96622549 1.04156863, 0.01794118 1.04156863))'::geometry,1,10.0,10.0,2,'house','residential'),
        ('POLYGON ((0.81813725 0.57132353, 0.81813725 0.87269608, 1.31955882 0.87269608, 1.31955882 0.57132353, 0.81813725 0.57132353))'::geometry,2,3.0,3.0,1,'house','building'),
        ('POLYGON ((1.53 1.52480392, 1.53 1.84696078, 1.85995098 1.84696078, 1.85995098 1.52480392, 1.53 1.52480392))'::geometry,3,20.0,20.0,3,'hospital','healthcare');

        """)
        String buildingCutted = Geoindicators.WorkflowGeoIndicators.cutBuilding(h2GIS, "grid", "building")
        Map buildingHeatingGroups = Geoindicators.WorkflowGeoIndicators.getHeatingBuildingGroups()
        String typeProportionTable = Geoindicators.GenericIndicators.typeProportion(h2GIS, buildingCutted, "id", "type", "grid", buildingHeatingGroups, null, "")
        Map tablesToJoin = ["grid": "id"]
        tablesToJoin.put(typeProportionTable, "id")
        Geoindicators.DataUtils.joinTables(h2GIS, tablesToJoin, "grid_types")
        assertEquals(3, h2GIS.firstRow("select count(*) as count from grid_types where AREA_FRACTION_INDIVIDUAL_HOUSING=1").count)
        assertEquals(1, h2GIS.firstRow("select count(*) as count from grid_types where AREA_FRACTION_TERTIARY=1").count)
        h2GIS.dropTable("grid", "building", typeProportionTable, buildingCutted, "grid_types")
    }
}
