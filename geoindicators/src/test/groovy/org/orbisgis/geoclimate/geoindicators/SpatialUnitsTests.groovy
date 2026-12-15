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

import org.junit.jupiter.api.BeforeAll
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Disabled
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.condition.EnabledIfSystemProperty
import org.junit.jupiter.api.io.TempDir
import org.locationtech.jts.geom.Geometry
import org.locationtech.jts.io.WKTReader
import org.orbisgis.data.H2GIS
import org.orbisgis.data.POSTGIS
import org.orbisgis.geoclimate.Geoindicators

import static org.junit.jupiter.api.Assertions.*

class SpatialUnitsTests {

    @TempDir
    static File folder

    def static dbProperties = [databaseName: 'orbisgis_db',
                               user        : 'orbisgis',
                               password    : 'orbisgis',
                               url         : 'jdbc:postgresql://localhost:5432/'
    ]
    static POSTGIS postGIS

    private static H2GIS h2GIS

    @BeforeAll
    static void beforeAll() {
        h2GIS = H2GIS.open(folder.getAbsolutePath() + File.separator + "spatialUnitsTests;AUTO_SERVER=TRUE")
        try {
            postGIS = POSTGIS.open(dbProperties)
        }catch (Exception exception){
            //eat
        }
        System.setProperty("test.postgis", Boolean.toString(postGIS != null));
    }

    @BeforeEach
    void beforeEach() {
        h2GIS.executeScript(getClass().getResourceAsStream("data_for_tests.sql"))
    }

    @Test
    void createTSUTest() {
        h2GIS """
                DROP TABLE IF EXISTS roads_tsu;
                CREATE TABLE roads_tsu AS SELECT * FROM road_test WHERE id_road <5
        """.toString()
        def outputTable = Geoindicators.SpatialUnits.createTSU(h2GIS, "roads_tsu", "", "")
        def countRows = h2GIS.firstRow "select count(*) as numberOfRows from $outputTable"
        assert 9 == countRows.numberOfRows
    }

    @Test
    void prepareGeometriesForTSUTest() {
        h2GIS.load(SpatialUnitsTests.getResource("road_test.geojson"), true)
        h2GIS.load(SpatialUnitsTests.getResource("rail_test.geojson"), true)
        h2GIS.load(SpatialUnitsTests.getResource("veget_test.geojson"), true)
        h2GIS.load(SpatialUnitsTests.getResource("hydro_test.geojson"), true)
        h2GIS.load(SpatialUnitsTests.getResource("zone_test.geojson"), true)

        def outputTableGeoms = Geoindicators.SpatialUnits.prepareTSUData(h2GIS,
                'zone_test', 'road_test', 'rail_test',
                'veget_test', 'hydro_test', "", "",
                10000, 2500, 10000, "block")

        assertNotNull(outputTableGeoms)

        assert h2GIS.hasTable(outputTableGeoms)

        def outputTable = Geoindicators.SpatialUnits.createTSU(h2GIS, outputTableGeoms, "", "tsu")
        assert h2GIS.getSpatialTable(outputTable).save(new File(folder, "tsu.shp").getAbsolutePath(), true)
        def countRows = h2GIS.firstRow "select count(*) as numberOfRows from $outputTable"
        assert 237 == countRows.numberOfRows

        // No overlap, and the box now touches the polygon below it
        def topo = h2GIS.firstRow("""SELECT SUM(ST_AREA(ST_INTERSECTION(a.the_geom, b.the_geom))) AS overlap,
                        SUM(CASE WHEN ST_TOUCHES(a.the_geom, b.the_geom) THEN 1 ELSE 0 END) AS touches
                        FROM $outputTable a, $outputTable b WHERE a.id_rsu < b.id_rsu""".toString())
        assertEquals(0d, topo.overlap as double, 1e-9)
        // No TSU has a part narrower than 2 cm anymore
        def thin = h2GIS.firstRow("""SELECT COUNT(*) AS nb FROM $outputTable
                        WHERE ST_AREA(ST_DIFFERENCE(the_geom, ST_BUFFER(ST_BUFFER(the_geom, -0.01, 'join=mitre'), 0.06, 'join=mitre'))) > 1e-6""".toString())
        assertEquals(0, thin.nb)
    }

    @Test
    void createRsuTest() {
        h2GIS.load(SpatialUnitsTests.getResource("road_test.geojson"), true)
        h2GIS.load(SpatialUnitsTests.getResource("rail_test.geojson"), true)
        h2GIS.load(SpatialUnitsTests.getResource("veget_test.geojson"), true)
        h2GIS.load(SpatialUnitsTests.getResource("hydro_test.geojson"), true)
        h2GIS.load(SpatialUnitsTests.getResource("zone_test.geojson"), true)

        def createRSU = Geoindicators.SpatialUnits.createTSU(h2GIS, "zone_test",1d,
                'road_test', 'rail_test',
                'veget_test', 'hydro_test',
                "", "", 10000d, 2500d,
                10000d, "block")

        assert createRSU

        assert h2GIS.getSpatialTable(createRSU).save(new File(folder, "rsu.shp").getAbsolutePath(), true)
        def countRows = h2GIS.firstRow "select count(*) as numberOfRows from $createRSU"
        assert 232 == countRows.numberOfRows
    }

    @Test
    void createBlocksTest() {
        h2GIS """
                DROP TABLE IF EXISTS build_tempo; 
                CREATE TABLE build_tempo AS SELECT * FROM building_test WHERE id_build <27
        """.toString()
        def outputTable = Geoindicators.SpatialUnits.createBlocks(h2GIS, "build_tempo", 0.01, "block")
        assertNotNull(outputTable)
        def countRows = h2GIS.firstRow "select count(*) as numberOfRows from $outputTable"
        assert 12 == countRows.numberOfRows
    }

    @Test
    void spatialJoinTest() {
        h2GIS """
                DROP TABLE IF EXISTS build_tempo; 
                CREATE TABLE build_tempo AS 
                    SELECT id_build, the_geom FROM building_test 
                    WHERE id_build < 9 OR id_build > 28 AND id_build < 30
        """
        String idColumnTarget = "id_rsu"
        def pRsu = Geoindicators.SpatialUnits.spatialJoin(h2GIS,
                "build_tempo", "rsu_test", idColumnTarget,
                false, 1, "test")
        assertNotNull(pRsu)
        h2GIS.eachRow("SELECT * FROM ${pRsu}") {
            row ->
                def expected = h2GIS.firstRow("SELECT ${idColumnTarget} FROM rsu_build_corr WHERE id_build = ${row.id_build}".toString())
                assert row[idColumnTarget] == expected[idColumnTarget]
        }
        idColumnTarget = "id_block"
        def pBlock = Geoindicators.SpatialUnits.spatialJoin(h2GIS, "build_tempo",
                "block_test", "id_block", false, 1, "test")

        h2GIS.eachRow("SELECT * FROM ${pBlock}".toString()) {
            row ->
                def expected = h2GIS.firstRow "SELECT ${idColumnTarget} FROM block_build_corr WHERE id_build = ${row.id_build}".toString()
                assert row[idColumnTarget] == expected[idColumnTarget]
        }
    }

    @Test
    void spatialJoinTest2() {
        h2GIS """
                DROP TABLE IF EXISTS geomTableA, geomTableB;
                CREATE TABLE geomTableA(idA int, the_geom geometry);
                CREATE TABLE geomTableB(idB int, the_geom geometry);
                INSERT INTO geomTableA VALUES (1, 'POLYGON((0 0, 10 0, 10 20, 0 20, 0 0))'),
                                        (2, 'POLYGON((10 5, 20 5, 20 20, 10 20, 10 5))'),
                                        (3, 'POLYGON((10 -10, 25 -10, 25 5, 10 5, 10 -10))');
                INSERT INTO geomTableB VALUES (1, 'POLYGON((0 0, 20 0, 20 20, 0 20, 0 0))'),
                                        (2, 'POLYGON((20 0, 30 0, 30 20, 20 20, 20 0))');
        """
        def pNbRelationsAll = Geoindicators.SpatialUnits.spatialJoin(h2GIS, "geomTableA", "geomTableB",
                "idB", false, null, "test")
        assertEquals 1, h2GIS.firstRow("SELECT count(*) as count FROM ${pNbRelationsAll} WHERE idA = 1 AND idB=1").count
        assertEquals 1, h2GIS.firstRow("SELECT count(*) as count  FROM ${pNbRelationsAll} WHERE idA = 2 AND idB=1").count
        assertEquals 2, h2GIS.firstRow("SELECT count(*) as count  FROM ${pNbRelationsAll} WHERE (idA = 3 AND idB=1) or (idA = 3 AND idB=2)").count


        def pPointOnSurface = Geoindicators.SpatialUnits.spatialJoin(h2GIS, "geomTableA",
                "geomTableB", "idB", true, null, "test")
        assert h2GIS.getTable(pPointOnSurface).getRowCount() == 2
    }


    @Test
    void prepareGeometriesForRSUWithFilterTest() {
        h2GIS.load(SpatialUnitsTests.getResource("road_test.geojson"), true)
        h2GIS.load(SpatialUnitsTests.getResource("rail_test.geojson"), true)
        h2GIS.load(SpatialUnitsTests.getResource("veget_test.geojson"), true)
        h2GIS.load(SpatialUnitsTests.getResource("hydro_test.geojson"), true)
        h2GIS.load(SpatialUnitsTests.getResource("zone_test.geojson"), true)
        def outputTableGeoms = Geoindicators.SpatialUnits.prepareTSUData(h2GIS,
                'zone_test', 'road_test', 'rail_test', 'veget_test',
                'hydro_test', "", "", 10000, 2500, 10000, "block")

        assertNotNull(outputTableGeoms)
        assert h2GIS.hasTable(outputTableGeoms)
        def outputTable = Geoindicators.SpatialUnits.createTSU(h2GIS, outputTableGeoms, "", "tsu")
        def countRows = h2GIS.firstRow "select count(*) as numberOfRows from $outputTable"

        assert 237 == countRows.numberOfRows
    }

    @Test
    void regularGridTestH2GIS() {
        def wktReader = new WKTReader()
        def box = wktReader.read('POLYGON((-180 -80, 180 -80, 180 80, -180 80, -180 -80))')
        def gridP = Geoindicators.SpatialUnits.createGrid(h2GIS, box, 1, 1)
        assertNotNull(gridP)
        assert h2GIS.hasTable(gridP)
        def countRows = h2GIS.firstRow "select count(*) as numberOfRows from $gridP".toString()
        assert 57600 == countRows.numberOfRows
    }

    @EnabledIfSystemProperty(named = "test.postgis", matches = "true")
    @Test
    void regularGridTestPOSTGIS() {
        postGIS.execute("DROP TABLE IF EXISTS grid")
        def wktReader = new WKTReader()
        def box = wktReader.read('POLYGON((-5 -5, 5 -5, 5 5, -5 5, -5 -5))')
        def outputTable = Geoindicators.SpatialUnits.createGrid(postGIS, box, 1, 1)
        assert outputTable
        assert postGIS.hasTable(outputTable)
        def countRows = postGIS.firstRow "select count(*) as numberOfRows from $outputTable"
        assert 100 == countRows.numberOfRows
    }

    @EnabledIfSystemProperty(named = "test.postgis", matches = "true")
    @Test
    void regularGridTestPOSTGISRowColAngle() {
        def box = new WKTReader().read('POLYGON((-5 -5, 5 -5, 5 5, -5 5, -5 -5))')
        def outputTable = Geoindicators.SpatialUnits.createGrid(postGIS, box, 7, 7, true, '', 45)
        assert outputTable
        assert 49 == postGIS.firstRow("select count(*) as nb from $outputTable".toString()).nb
    }

    @EnabledIfSystemProperty(named = "test.postgis", matches = "true")
    @Test
    void regularGridTestPOSTGISAngle() {
        def box = new WKTReader().read('POLYGON((0 0, 2 0, 2 2, 0 0))')
        def outputTable = Geoindicators.SpatialUnits.createGrid(postGIS, box, 4, 4, false, '', -45)
        assert outputTable
        assert 1 == postGIS.firstRow("select count(*) as nb from $outputTable".toString()).nb
        Geometry cell = postGIS.firstRow("select the_geom from $outputTable".toString()).the_geom
        Geometry expected = new WKTReader().read('POLYGON ((0 0, 2.8284271247461903 -2.82842712474619, 5.656854249492381 0, 2.82842712474619 2.8284271247461903, 0 0))')
        assertEquals(0, cell.symDifference(expected).getArea(), 1e-9)
    }

    @Test
    void regularGridTestH2GISRowColAngle() {
        def box = new WKTReader().read('POLYGON((-5 -5, 5 -5, 5 5, -5 5, -5 -5))')
        def outputTable = Geoindicators.SpatialUnits.createGrid(h2GIS, box, 7, 7, true, '', 45)
        assert outputTable
        def stats = h2GIS.firstRow("""select count(*) as nb, sum(st_area(the_geom)) as area,
                    max(id_col) as ncol, max(id_row) as nrow from $outputTable""".toString())
        assert 49 == stats.nb
        assert 7 == stats.ncol
        assert 7 == stats.nrow
        //The square rotated by 45 degrees is covered by a grid of side 10*sqrt(2)
        assertEquals(200d, stats.area as double, 1e-6)
        //Each cell edge must be oriented at 45 degrees
        Geometry cell = h2GIS.firstRow("select the_geom from $outputTable limit 1".toString()).the_geom
        def c = cell.getCoordinates()
        double edgeAngle = Math.toDegrees(Math.atan2(c[1].y - c[0].y, c[1].x - c[0].x))
        assertEquals(45d, ((edgeAngle % 90) + 90) % 90, 1e-6)
    }

    @Test
    void regularGridTestH2GISAngle() {
        def box = new WKTReader().read('POLYGON((0 0, 2 0, 2 2, 0 0))')
        def outputTable = Geoindicators.SpatialUnits.createGrid(h2GIS, box, 4, 4, false, '', -45)
        assert outputTable
        assert 1 == h2GIS.firstRow("select count(*) as nb from $outputTable".toString()).nb
        Geometry cell = h2GIS.firstRow("select the_geom from $outputTable".toString()).the_geom
        Geometry expected = new WKTReader().read('POLYGON ((0 0, 2.8284271247461903 -2.82842712474619, 5.656854249492381 0, 2.82842712474619 2.8284271247461903, 0 0))')
        assertEquals(0, cell.symDifference(expected).getArea(), 1e-9)
    }

    @Test
    void regularGridTestH2GISFullTurn() {
        def box = new WKTReader().read('POLYGON((0 0, 10 0, 10 5, 0 5, 0 0))')
        def grid0 = Geoindicators.SpatialUnits.createGrid(h2GIS, box, 2, 2, false, 'a0')
        def grid360 = Geoindicators.SpatialUnits.createGrid(h2GIS, box, 2, 2, false, 'a360', 360)
        assert 0 == h2GIS.firstRow("""select count(*) as nb from $grid0 a, $grid360 b
                where a.id_grid = b.id_grid and not st_equals(a.the_geom, b.the_geom)""".toString()).nb
        assert h2GIS.getRowCount(grid0) == h2GIS.getRowCount(grid360)
    }

    @Test
    void regularGridTestInvalidAngle() {
        def box = new WKTReader().read('POLYGON((0 0, 10 0, 10 5, 0 5, 0 0))')
        assertThrows(IllegalArgumentException.class, () ->
                Geoindicators.SpatialUnits.createGrid(h2GIS, box, 2, 2, false, '', Double.NaN))
    }

    @Test
    void createGridRotated4326() {
        def box = new WKTReader().read('POLYGON((0 0, 1 0, 1 1, 0 1, 0 0))')
        box.setSRID(4326)
        assertThrows(IllegalArgumentException.class, () ->
                Geoindicators.WorkflowGeoIndicators.createGrid(h2GIS, box, 100, 100, 2154, false, 30))
    }

    @Test
    void sprawlAreasTest1() {
        //Data for test
        h2GIS.execute("""
        --Grid values
        DROP TABLE IF EXISTS grid;
        CREATE TABLE grid AS SELECT  * EXCEPT(ID), id as id_grid, 104 AS LCZ_PRIMARY FROM 
        ST_MakeGrid('POLYGON((0 0, 9 0, 9 9, 0 0))'::GEOMETRY, 1, 1);
        --Center cell urban
        UPDATE grid SET LCZ_PRIMARY= 1 WHERE id_row = 5 AND id_col = 5;
        UPDATE grid SET LCZ_PRIMARY= 1 WHERE id_row = 6 AND id_col = 4; 
        UPDATE grid SET LCZ_PRIMARY= 1 WHERE id_row = 6 AND id_col = 5;
        UPDATE grid SET LCZ_PRIMARY= 1 WHERE id_row = 6 AND id_col = 6; 
        UPDATE grid SET LCZ_PRIMARY= 1 WHERE id_row = 5 AND id_col = 6; 
        """.toString())
        String sprawl_areas = Geoindicators.SpatialUnits.computeSprawlAreas(h2GIS, "grid", 0)
        assertEquals(1, h2GIS.firstRow("select count(*) as count from $sprawl_areas".toString()).count)
        assertEquals(5, h2GIS.firstRow("select st_area(the_geom) as area from $sprawl_areas".toString()).area, 0.0001)
    }

    @Test
    void sprawlAreasTest2() {
        //Data for test
        h2GIS.execute("""
        --Grid values
        DROP TABLE IF EXISTS grid;
        CREATE TABLE grid AS SELECT  * EXCEPT(ID), id as id_grid, 105 AS LCZ_PRIMARY FROM 
        ST_MakeGrid('POLYGON((0 0, 9 0, 9 9, 0 0))'::GEOMETRY, 1, 1);
        """.toString())
        String sprawl_areas = Geoindicators.SpatialUnits.computeSprawlAreas(h2GIS, "grid", 0)
        assertEquals(1, h2GIS.firstRow("select count(*) as count from $sprawl_areas".toString()).count)
        assertEquals(81, h2GIS.firstRow("select st_union(st_accum(the_geom)) as the_geom from $sprawl_areas".toString()).the_geom.getArea())
    }

    @Test
    void sprawlAreasTest3() {
        //Data for test
        h2GIS.execute("""
        --Grid values
        DROP TABLE IF EXISTS grid;
        CREATE TABLE grid AS SELECT  * EXCEPT(ID), id as id_grid,104 AS LCZ_PRIMARY FROM 
        ST_MakeGrid('POLYGON((0 0, 9 0, 9 9, 0 0))'::GEOMETRY, 1, 1);        
        UPDATE grid SET LCZ_PRIMARY= 1  WHERE id_row = 4 AND id_col = 4; 
        UPDATE grid SET LCZ_PRIMARY= 1  WHERE id_row = 4 AND id_col = 5; 
        UPDATE grid SET LCZ_PRIMARY= 1  WHERE id_row = 4 AND id_col = 6; 
        UPDATE grid SET LCZ_PRIMARY= 1  WHERE id_row = 5 AND id_col = 4; 
        UPDATE grid SET LCZ_PRIMARY= 1  WHERE id_row = 5 AND id_col = 6; 
        UPDATE grid SET LCZ_PRIMARY= 1  WHERE id_row = 6 AND id_col = 4;
        UPDATE grid SET LCZ_PRIMARY= 1  WHERE id_row = 6 AND id_col = 5;
        UPDATE grid SET LCZ_PRIMARY= 1  WHERE id_row = 6 AND id_col = 6;
        """.toString())
        String sprawl_areas = Geoindicators.SpatialUnits.computeSprawlAreas(h2GIS, "grid", 0)
        assertEquals(1, h2GIS.firstRow("select count(*) as count from $sprawl_areas".toString()).count)
        assertEquals(9, h2GIS.firstRow("select st_area(the_geom) as area from $sprawl_areas".toString()).area, 0.0001)
    }

    @Test
    void sprawlAreasTest4() {
        //Data for test
        h2GIS.execute("""
        --Grid values
        DROP TABLE IF EXISTS grid;
        CREATE TABLE grid AS SELECT  * EXCEPT(ID), id as id_grid, 104 AS LCZ_PRIMARY FROM 
        ST_MakeGrid('POLYGON((0 0, 9 0, 9 9, 0 0))'::GEOMETRY, 1, 1);       
        UPDATE grid SET LCZ_PRIMARY= 1  WHERE id_row = 4 AND id_col = 4; 
        UPDATE grid SET LCZ_PRIMARY= 1  WHERE id_row = 4 AND id_col = 5; 
        UPDATE grid SET LCZ_PRIMARY= 1  WHERE id_row = 4 AND id_col = 6; 
        UPDATE grid SET LCZ_PRIMARY= 1  WHERE id_row = 5 AND id_col = 4; 
        UPDATE grid SET LCZ_PRIMARY= 1  WHERE id_row = 5 AND id_col = 6; 
        UPDATE grid SET LCZ_PRIMARY= 1  WHERE id_row = 6 AND id_col = 4;
        UPDATE grid SET LCZ_PRIMARY= 1  WHERE id_row = 6 AND id_col = 5;
        UPDATE grid SET LCZ_PRIMARY= 1  WHERE id_row = 6 AND id_col = 6;
        
        UPDATE grid SET LCZ_PRIMARY= 1  WHERE id_row = 9 AND id_col = 9; 
        UPDATE grid SET LCZ_PRIMARY= 1  WHERE id_row = 1 AND id_col = 1; 
        """.toString())
        String sprawl_areas = Geoindicators.SpatialUnits.computeSprawlAreas(h2GIS, "grid", 0)
        assertEquals(3, h2GIS.firstRow("select count(*) as count from $sprawl_areas".toString()).count)
        assertEquals(11, h2GIS.firstRow("select st_area(st_accum(the_geom)) as area from $sprawl_areas".toString()).area, 0.0001)
    }

    @Test
    void inverseGeometriesTest1() {
        //Data for test
        h2GIS.execute("""
        DROP TABLE IF EXISTS polygons;
        CREATE TABLE polygons AS SELECT  'POLYGON ((160 290, 260 290, 260 190, 160 190, 160 290))'::GEOMETRY as the_geom;  
        """.toString())
        String inverse = Geoindicators.SpatialUnits.inversePolygonsLayer(h2GIS, "polygons")
        assertEquals(1, h2GIS.firstRow("select count(*) as count from $inverse".toString()).count)
        assertTrue(h2GIS.firstRow("select st_accum(the_geom) as the_geom from $inverse".toString()).the_geom.isEmpty())
    }

    @Test
    void inverseGeometriesTest2() {
        def wktReader = new WKTReader()
        Geometry expectedGeom = wktReader.read("POLYGON ((160 190, 260 190, 260 290, 320 290, 320 150, 240 150, 240 80, 160 80, 160 190))")
        //Data for test
        h2GIS.execute("""
        DROP TABLE IF EXISTS polygons;
        CREATE TABLE polygons AS SELECT  'MULTIPOLYGON (((160 290, 260 290, 260 190, 160 190, 160 290)), 
        ((240 150, 320 150, 320 80, 240 80, 240 150)))'::GEOMETRY as the_geom;  
        """.toString())
        String inverse = Geoindicators.SpatialUnits.inversePolygonsLayer(h2GIS, "polygons")
        assertEquals(1, h2GIS.firstRow("select count(*) as count from $inverse".toString()).count)
        assertTrue(expectedGeom.equals(h2GIS.firstRow("select the_geom  from $inverse".toString()).the_geom))
    }

    @Test
    void inverseGeometriesTest3() {
        def wktReader = new WKTReader()
        Geometry expectedGeom = wktReader.read("MULTIPOLYGON (((160 190, 260 190, 260 290, 320 290, 320 150, 240 150, 240 80, 160 80, 160 190)), ((230 265, 230 230, 189 230, 189 265, 230 265)))")
        //Data for test
        h2GIS.execute("""
        DROP TABLE IF EXISTS polygons;
        CREATE TABLE polygons AS SELECT  'MULTIPOLYGON (((160 290, 260 290, 260 190, 160 190, 160 290),  
        (189 265, 230 265, 230 230, 189 230, 189 265)), ((240 150, 320 150, 320 80, 240 80, 240 150)))'::GEOMETRY as the_geom;  
        """.toString())
        String inverse = Geoindicators.SpatialUnits.inversePolygonsLayer(h2GIS, "polygons")
        assertEquals(2, h2GIS.firstRow("select count(*) as count from $inverse".toString()).count)
        assertTrue(expectedGeom.equals(h2GIS.firstRow("select st_accum(the_geom) as the_geom  from $inverse".toString()).the_geom))
    }

    @Test
    @Disabled
    void sprawlAreasTestIntegration() {
        //Data for test
        String path = "geoclimate_data/"
        String grid_scales = h2GIS.load("${path}grid_indicators.geojson")
        String sprawl_areas = Geoindicators.SpatialUnits.computeSprawlAreas(h2GIS, grid_scales, 100)
        String distances = Geoindicators.GridIndicators.gridDistances(h2GIS, sprawl_areas, grid_scales, "id_grid")
        h2GIS.save(distances, "/tmp/distances.fgb", true)

        //Method to compute the cool areas distances
        String cool_areas = Geoindicators.SpatialUnits.extractCoolAreas(h2GIS, grid_scales, sprawl_areas)
        h2GIS.save(cool_areas, "/tmp/cool_areas.fgb", true)
        String inverse_cool_areas = Geoindicators.SpatialUnits.inversePolygonsLayer(h2GIS, sprawl_areas, cool_areas)
        h2GIS.save(inverse_cool_areas, "/tmp/inverse_cool_areas.fgb", true)
        distances = Geoindicators.GridIndicators.gridDistances(h2GIS, inverse_cool_areas, grid_scales, "id_grid")
        h2GIS.save(distances, "/tmp/cool_inverse_distances.fgb", true)
    }

    /**
     * A test to debug test creation with some inputs data
     */
    @Disabled
    @Test
    void debugTSUTest() {
        String path = "/tmp/geoclimate"
        String zone = h2GIS.load(path + File.separator + "zone.fgb")
        String road = h2GIS.load(path + File.separator + "road.fgb")
        String rail = h2GIS.load(path + File.separator + "rail.fgb")
        String vegetation = h2GIS.load(path + File.separator + "vegetation.fgb")
        String water = h2GIS.load(path + File.separator + "water.fgb")
        String sea_land_mask = null//h2GIS.load(path + File.separator + "sea_land_mask.fgb")
        String urban_areas = h2GIS.load(path + File.separator + "urban_areas.fgb")
        double surface_vegetation = 10000
        double surface_hydro = 2500
        double surface_urban_areas = 10000
        double area = 1
        String rsu = Geoindicators.SpatialUnits.createTSU(h2GIS, zone,
                area, road, rail, vegetation,
                water, sea_land_mask, urban_areas,
                surface_vegetation, surface_hydro, surface_urban_areas, "rsu")
        if (rsu) {
            h2GIS.save(rsu, "/tmp/rsu.fgb", true)
        }
    }

    /**
     * A test to debug test creation with some inputs data
     */
    @Disabled
    @Test
    void debugRemoveNarrowRSUTest() {
        String path = "/tmp"
        String zone = h2GIS.load(path + File.separator + "zone_input.fgb", true)
        String rsuToModify_input = h2GIS.load(path + File.separator + "rsuToModify_input.fgb", true)
        String water = h2GIS.load(path + File.separator + "water_input.fgb", true)
        //Keep a copy of the input : removeNarrowRSU renames it when there is no land RSU
        h2GIS.execute("""DROP TABLE IF EXISTS rsu_input_copy;
                CREATE TABLE rsu_input_copy AS SELECT * FROM $rsuToModify_input""".toString())
        def rsuWithoutLong = Geoindicators.SpatialUnits.removeNarrowRSU(h2GIS, rsuToModify_input,
                water, zone, 1d, "test")
        assertNotNull(rsuWithoutLong)
        h2GIS.save(rsuWithoutLong, path + File.separator + "rsuWithoutLong.fgb", true)

        //No holes
        def holes = h2GIS.firstRow("""SELECT ST_AREA(ST_DIFFERENCE(
                    (SELECT ST_UNION(ST_ACCUM(THE_GEOM)) FROM rsu_input_copy),
                    (SELECT ST_UNION(ST_ACCUM(THE_GEOM)) FROM $rsuWithoutLong))) AS area""".toString()).area
        //Check overlaps between output RSU
        h2GIS.createSpatialIndex(rsuWithoutLong)
        def overlaps = h2GIS.firstRow("""SELECT COALESCE(SUM(ST_AREA(ST_INTERSECTION(a.THE_GEOM, b.THE_GEOM))), 0) AS area
                    FROM $rsuWithoutLong a, $rsuWithoutLong b
                    WHERE a.THE_GEOM && b.THE_GEOM AND a.ID_RSU < b.ID_RSU
                    AND ST_INTERSECTS(a.THE_GEOM, b.THE_GEOM)""".toString()).area
        //Remaining long RSU
        def nbLong = h2GIS.firstRow("""SELECT COUNT(*) AS count FROM $rsuWithoutLong
                    WHERE ST_AREA(THE_GEOM) / ST_AREA(ST_MINIMUMRECTANGLE(THE_GEOM)) < 0.4""".toString()).count
        println("""
                   Input RSU : ${h2GIS.getRowCount("rsu_input_copy")}
                   Output RSU : ${h2GIS.getRowCount(rsuWithoutLong)}
                   Holes (in m²) : $holes
                   Overlaps (in m²) : $overlaps
                   Long RSU remaining : $nbLong
                """)
        h2GIS.dropTable("rsu_input_copy")
    }


    @Test
    void sprawlAreasTest5() {
        //Data for test
        h2GIS.execute("""
        --Grid values
        DROP TABLE IF EXISTS grid;
        CREATE TABLE grid AS SELECT  * EXCEPT(ID), id as id_grid, 104 AS LCZ_PRIMARY FROM 
        ST_MakeGrid('POLYGON((0 0, 2500 0, 2500 2500, 0 0))'::GEOMETRY, 250, 250);
        --Center cell urban
        UPDATE grid SET LCZ_PRIMARY= 1 WHERE id_row = 5 AND id_col = 5;
        UPDATE grid SET LCZ_PRIMARY= 1 WHERE id_row = 6 AND id_col = 4; 
        UPDATE grid SET LCZ_PRIMARY= 1 WHERE id_row = 6 AND id_col = 5;
        UPDATE grid SET LCZ_PRIMARY= 1 WHERE id_row = 6 AND id_col = 6; 
        UPDATE grid SET LCZ_PRIMARY= 1 WHERE id_row = 5 AND id_col = 6; 
        """.toString())
        String sprawl_areas = Geoindicators.SpatialUnits.computeSprawlAreas(h2GIS, "grid", 250/2)
        assertEquals(1, h2GIS.firstRow("select count(*) as count from $sprawl_areas".toString()).count)
        assertEquals(312500, h2GIS.firstRow("select st_area(the_geom) as area from $sprawl_areas".toString()).area, 0.0001)
    }

    @Test
    void createTsuRemoveWrongShapesTest() {
        h2GIS.load(SpatialUnitsTests.getResource("road_wrongshape_test.geojson"), true)
        h2GIS.load(SpatialUnitsTests.getResource("rail_wrongshape_test.geojson"), true)
        h2GIS.load(SpatialUnitsTests.getResource("vegetation_wrongshape_test.geojson"), true)
        h2GIS.load(SpatialUnitsTests.getResource("water_wrongshape_test.geojson"), true)
        h2GIS.load(SpatialUnitsTests.getResource("zone_wrongshape_test.fgb"), true)
        h2GIS.load(SpatialUnitsTests.getResource("sea_land_mask_wrongshape_test.geojson"), true)
        h2GIS.load(SpatialUnitsTests.getResource("urban_areas_wrongshape_test.geojson"), true)

        def createRSU = Geoindicators.SpatialUnits.createTSU(h2GIS, "zone_wrongshape_test", 1d,
                'road_wrongshape_test', 'rail_wrongshape_test',
                'vegetation_wrongshape_test', 'water_wrongshape_test',
                "sea_land_mask_wrongshape_test", "urban_areas_wrongshape_test",
                10000d, 2500d,
                10000d, "test")
        assertNotNull(createRSU)
        def rsuWithoutLong = Geoindicators.SpatialUnits.removeNarrowRSU(h2GIS, createRSU,
                'water_wrongshape_test', "zone_wrongshape_test", 1d, "test")
        assertNotNull(rsuWithoutLong)
        assertTrue(h2GIS.getRowCount(rsuWithoutLong) > 0)
        assertEquals(0, h2GIS.firstRow("SELECT COUNT(*) AS count FROM $rsuWithoutLong WHERE ST_ISEMPTY(THE_GEOM)".toString()).count)
        //The new RSU layer must not have any holes
        assertTrue(h2GIS.firstRow("""SELECT ST_AREA(ST_DIFFERENCE(
                    (SELECT ST_UNION(ST_ACCUM(THE_GEOM)) FROM $createRSU),
                    (SELECT ST_UNION(ST_ACCUM(THE_GEOM)) FROM $rsuWithoutLong))) AS area""".toString()).area < 1)
    }

    @Test
    void buildSpatialJoinLargestOverlapTest() {
        h2GIS.execute("""
                DROP TABLE IF EXISTS build_tempo; 
                CREATE TABLE build_tempo AS 
                    SELECT id_build, the_geom FROM building_test 
                    WHERE id_build < 9 OR id_build > 28 AND id_build < 30
        """)
        String idColumnTarget = "id_rsu"
        def pRsu = Geoindicators.SpatialUnits.buildSpatialJoin(h2GIS,
                "build_tempo", "id_build", "rsu_test", idColumnTarget,
                true, "test")
        assertNotNull(pRsu)
        h2GIS.eachRow("SELECT * FROM ${pRsu}") {
            row ->
                def expected = h2GIS.firstRow("SELECT ${idColumnTarget} FROM rsu_build_corr WHERE id_build = ${row.id_build}".toString())
                assert row[idColumnTarget] == expected[idColumnTarget]
        }
        idColumnTarget = "id_block"
        def pBlock = Geoindicators.SpatialUnits.buildSpatialJoin(h2GIS, "build_tempo", "id_build",
                "block_test", "id_block", true, "test")

        h2GIS.eachRow("SELECT * FROM ${pBlock}".toString()) {
            row ->
                def expected = h2GIS.firstRow "SELECT ${idColumnTarget} FROM block_build_corr WHERE id_build = ${row.id_build}".toString()
                assert row[idColumnTarget] == expected[idColumnTarget]
        }
    }

    @Test
    void buildSpatialJoinTest() {
        h2GIS.execute("""
                DROP TABLE IF EXISTS geomTableA, geomTableB;
                CREATE TABLE geomTableA(idA int, the_geom geometry);
                CREATE TABLE geomTableB(idB int, the_geom geometry);
                INSERT INTO geomTableA VALUES (1, 'POLYGON((0 0, 10 0, 10 20, 0 20, 0 0))'),
                                        (2, 'POLYGON((10 5, 20 5, 20 20, 10 20, 10 5))'),
                                        (3, 'POLYGON((10 -10, 25 -10, 25 5, 10 5, 10 -10))');
                INSERT INTO geomTableB VALUES (1, 'POLYGON((0 0, 20 0, 20 20, 0 20, 0 0))'),
                                        (2, 'POLYGON((20 0, 30 0, 30 20, 20 20, 20 0))');
        """)
        // All the relations
        def pNbRelationsAll = Geoindicators.SpatialUnits.buildSpatialJoin(h2GIS, "geomTableA", "idA", "geomTableB",
                "idB", false, "test")
        // Only the ids and the shared area are stored
        assertEquals(["IDA", "IDB", "AREA"], h2GIS.getColumnNames(pNbRelationsAll).collect { it.toUpperCase() })
        assertEquals 1, h2GIS.firstRow("SELECT count(*) as count FROM ${pNbRelationsAll} WHERE idA = 1 AND idB=1").count
        assertEquals 1, h2GIS.firstRow("SELECT count(*) as count  FROM ${pNbRelationsAll} WHERE idA = 2 AND idB=1").count
        assertEquals 2, h2GIS.firstRow("SELECT count(*) as count  FROM ${pNbRelationsAll} WHERE (idA = 3 AND idB=1) or (idA = 3 AND idB=2)").count
        assertEquals 50, h2GIS.firstRow("SELECT AREA FROM ${pNbRelationsAll} WHERE idA = 3 AND idB=1").AREA, 0.0001
        assertEquals 25, h2GIS.firstRow("SELECT AREA FROM ${pNbRelationsAll} WHERE idA = 3 AND idB=2").AREA, 0.0001

        // Only the relation with the largest overlap
        def pLargestOverlap = Geoindicators.SpatialUnits.buildSpatialJoin(h2GIS, "geomTableA", "idA", "geomTableB",
                "idB", true, "test")
        assertEquals 3, h2GIS.getRowCount(pLargestOverlap)
        assertEquals 1, h2GIS.firstRow("SELECT idB FROM ${pLargestOverlap} WHERE idA = 1").idB
        assertEquals 1, h2GIS.firstRow("SELECT idB FROM ${pLargestOverlap} WHERE idA = 2").idB
        assertEquals 1, h2GIS.firstRow("SELECT idB FROM ${pLargestOverlap} WHERE idA = 3").idB
        assertEquals 50, h2GIS.firstRow("SELECT AREA FROM ${pLargestOverlap} WHERE idA = 3").AREA, 0.0001
    }

    @Test
    void gridRotationTest() {
        Geometry zone = new WKTReader().read('POLYGON((0 -10, 10 0, 0 10, -10 0, 0 -10))')
        def gridEnvelope = Geoindicators.SpatialUnits.createGrid(h2GIS, zone.getEnvelope(), 2, 2, false, 'env', 45)
        def gridZone = Geoindicators.SpatialUnits.createGrid(h2GIS, zone, 2, 2, false, 'zone', 45)
        //The envelope is rotated by 45 degrees
        assert 225 == h2GIS.getRowCount(gridEnvelope)
        //The zone is rotated by 45 degrees
        def stats = h2GIS.firstRow("""select count(*) as nb, max(id_col) as ncol, max(id_row) as nrow,
                    st_union(st_accum(the_geom)) as the_geom from $gridZone""".toString())
        assert 64 == stats.nb
        assert 8 == stats.ncol
        assert 8 == stats.nrow
        assertEquals(0d, zone.difference(stats.the_geom as Geometry).getArea(), 1e-6)
    }

    @Disabled
    @Test
    void debugCleanRSUTest() {
        String path = "/tmp"
        String zone = h2GIS.load(path + File.separator + "zone_input.fgb", true)
        String water = h2GIS.load(path + File.separator + "water_input.fgb", true)
        ["removeNarrowRSU"].each { method ->
            String rsuToModify_input = h2GIS.load(path + File.separator + "rsuToModify_input.fgb", true)
            long start = System.currentTimeMillis()
            String rsuCleaned = Geoindicators.SpatialUnits."$method"(h2GIS, rsuToModify_input,
                    water, zone, 1d, "test")
            long time = System.currentTimeMillis() - start
            h2GIS.save(rsuCleaned, path + File.separator + "${method}.fgb", true)
            def holes = h2GIS.firstRow("""SELECT ST_AREA(ST_DIFFERENCE(
                    (SELECT ST_UNION(ST_ACCUM(THE_GEOM)) FROM $rsuToModify_input),
                    (SELECT ST_UNION(ST_ACCUM(THE_GEOM)) FROM $rsuCleaned))) AS area""".toString()).area
            h2GIS.createSpatialIndex(rsuCleaned)
            def overlaps = h2GIS.firstRow("""SELECT COALESCE(SUM(ST_AREA(ST_INTERSECTION(a.THE_GEOM, b.THE_GEOM))), 0) AS area
                    FROM $rsuCleaned a, $rsuCleaned b
                    WHERE a.THE_GEOM && b.THE_GEOM AND a.ID_RSU < b.ID_RSU
                    AND ST_INTERSECTS(a.THE_GEOM, b.THE_GEOM)""".toString()).area
            def nbLong = h2GIS.firstRow("""SELECT COUNT(*) AS count FROM $rsuCleaned
                    WHERE ST_AREA(THE_GEOM) / ST_AREA(ST_MINIMUMRECTANGLE(THE_GEOM)) < 0.4""".toString()).count
            println("$method : ${h2GIS.getRowCount(rsuCleaned)} RSU, holes $holes m², overlaps $overlaps m², long RSU $nbLong, ${time} ms")
        }
    }

    @Disabled
    @Test
    void debugTest() {
        String building = h2GIS.load("/tmp/aspect_ratio/buildings_with_height2.geojson", true)
        String grid = h2GIS.load("/tmp/aspect_ratio/geo_grid.geojson", true)

        def smallestCommun = Geoindicators.RsuIndicators.smallestCommunGeometry(h2GIS,
                grid, "CELL_ID", building, "", "",
                "", "", "","aspect")

        h2GIS.save(smallestCommun, "/tmp/smallest.csv",true)
    }
}