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
package org.orbisgis.geoclimate.osm

import groovy.transform.BaseScript
import groovy.transform.Field
import org.h2gis.functions.spatial.crs.ST_Transform
import org.h2gis.utilities.FileUtilities
import org.h2gis.utilities.GeographyUtilities
import org.locationtech.jts.geom.Geometry
import org.locationtech.jts.geom.MultiPolygon
import org.locationtech.jts.geom.Polygon
import org.orbisgis.data.H2GIS
import org.orbisgis.data.api.dataset.ITable
import org.orbisgis.data.jdbc.JdbcDataSource
import org.orbisgis.geoclimate.Geoindicators
import org.orbisgis.geoclimate.osmtools.OSMTools
import org.orbisgis.geoclimate.osmtools.utils.OSMElement

import java.sql.SQLException

@BaseScript OSM OSM


@Field static List<String> OVERPASS_DEFAULT_ENDPOINTS = ["https://overpass-api.de/api",
                                                         "https://overpass.private.coffee/api",
                                                         "https://maps.vk.com/osm/tools/overpass/api"]
/**
 * Extract OSM data and compute geoindicators.
 *
 * The parameters of the processing chain is defined
 * from a configuration file or a Map.
 * The configuration file is stored in a json format
 *
 * @param input The path of the configuration file or a Map
 *
 * The input file or the Map supports the following entries
 *
 * * {
 *  * [OPTIONAL ENTRY] "description" :"A description for the configuration file"
 *  *
 *  * [OPTIONAL ENTRY] "geoclimatedb" : { // Local H2GIS database used to run the processes
 *  *                                    // A default db is build when this entry is not specified
 *  *         "folder" : "/tmp/", //The folder to store the database
 *  *         "name" : "geoclimate_db;AUTO_SERVER=TRUE" // A name for the database
 *  *         "delete" :false
 *  *     },
 *  * [REQUIRED]   "input" : {
 *  *            "locations" : ["filter"] // OSM filter to extract the data. Can be a place name supported by nominatim
 *                                  // e.g "osm" : ["oran", "plourivo"]
 *                                  // or bbox expressed as "osm" : [[38.89557963573336,-77.03930318355559,38.89944983078282,-77.03364372253417]]
 *  *           "all":true //optional value if the user wants to download a limited set of data. Default is true to download all OSM elements
 *  *           "area" : 2000 //optional value to control the area ov the OSM BBox, default is 1000 km²
 *              }
 *  *             ,
 *  *  [OPTIONAL ENTRY]  "output" :{ //If not ouput is set the results are keep in the local database
 *  *             "srid" : //optional value to reproject the data
 *  *             "domain" : // optional string value to filter the geometry to the zone or the zone_extended
 *  *             "folder" : "/tmp/myResultFolder" //tmp folder to store the computed layers in a fgb format,
 *  *             "database": { //database parameters to store the computed layers.
 *  *                  "user": "-",
 *  *                  "password": "-",
 *  *                  "url": "postgresql://", //JDBC url to connect with the database
 *  *                  "tables": { //table names to store the result layers. Create the table if it doesn't exist
 *  *                      "building_indicators":"building_indicators",
 *  *                      "block_indicators":"block_indicators",
 *  *                      "rsu_indicators":"rsu_indicators",
 *  *                      "rsu_lcz":"rsu_lcz",
 *  *                      "zones":"zones"},
 *  *                   "excluded_columns"  : { //optional array to specify the columns to exclude
                            "rsu_indicators" : {"the_geom"},
                            "rsu_lcz"         : {"the_geom"},
                            "building_indicators"  : {"the_geom"}}
 *                          }
 *  *     },
 *  *     ,
 *  *   [OPTIONAL ENTRY]  "parameters":
 *  *     {"distance" : 1000,
 *  *         "prefixName": "",
 *  *        rsu_indicators:{
 *  *         "indicatorUse": ["LCZ", "UTRF", "TEB", "TARGET"],
 *  *         "svfSimplified": false,
 *  *         "mapOfWeights":
 *  *         {"sky_view_factor": 1,
 *  *             "aspect_ratio": 1,
 *  *             "building_surface_fraction": 1,
 *  *             "impervious_surface_fraction" : 1,
 *  *             "pervious_surface_fraction": 1,
 *  *             "height_of_roughness_elements": 1,
 *  *             "terrain_roughness_length": 1},
 *  *         "hLevMin": 3,
 *  *         "hLevMax": 15,
 *  *         "hThreshold": 10
 *          }
 *  *     }
 *  *     }
 *  The parameters entry tag contains all geoclimate chain parameters.
 *  When a parameter is not specificied a default value is set.
 *
 * - distance The integer value to expand the envelope of zone when recovering the data
 * - distance The integer value to expand the envelope of zone when recovering the data
 * (some objects may be badly truncated if they are not within the envelope)
 * - indicatorUse List of geoindicator types to compute (default ["LCZ", "UTRF", "TEB""]
 *                  --> "LCZ" : compute the indicators needed for the LCZ classification (Stewart et Oke, 2012)
 *                  --> "UTRF" : compute the indicators needed for the urban typology classification (Bocher et al., 2017)
 *                  --> "TEB" : compute the indicators needed for the Town Energy Balance model
 * - svfSimplified A boolean indicating whether or not the simplified version of the SVF should be used. This
 * version is faster since it is based on a simple relationship between ground SVF calculated at RSU scale and
 * facade density (Bernard et al. 2018).
 * - prefixName A prefix used to name the output table (default ""). Could be useful in case the user wants to
 * investigate the sensibility of the chain to some input parameters
 * - grid_indicators Optional map to compute indicators on a regular grid :
 *      --> "x_size", "y_size" : size of the cells in meters, or number of columns and rows if rowCol is true
 *      --> "rowCol" : true if x_size and y_size are the number of columns and rows (default false)
 *      --> "angle" : rotation of the grid in degrees, counter-clockwise, around the centre of the grid domain (default 0).
 *          A rotated grid can only be saved in the fgb format
 *      --> "output" : "fgb" (default) or "asc". The asc format needs square and not rotated cells
 *      --> "domain" : "zone" or "zone_extended", the area covered by the grid
 *      --> "indicators" : list of grid indicators to compute
 * - mapOfWeights Values that will be used to increase or decrease the weight of an indicator (which are the key
 * of the map) for the LCZ classification step (default : all values to 1)
 * - hLevMin Minimum building level height
 *
 * @return
 * a map with the name of zone and a list of the output tables computed and stored in the local database, otherwise throw an error.
 *
 * References:
 * --> Bocher, E., Petit, G., Bernard, J., & Palominos, S. (2018). A geoprocessing framework to compute
 * urban indicators: The MApUCE tools chain. Urban climate, 24, 153-174.
 * --> Jérémy Bernard, Erwan Bocher, Gwendall Petit, Sylvain Palominos. Sky View Factor Calculation in
 * Urban Context: Computational Performance and Accuracy Analysis of Two Open and Free GIS Tools. Climate ,
 * MDPI, 2018, Urban Overheating - Progress on Mitigation Science and Engineering Applications, 6 (3), pp.60.
 * --> Stewart, Ian D., and Tim R. Oke. "Local climate zones for urban temperature studies." Bulletin of the American
 * Meteorological Society 93, no. 12 (2012): 1879-1900.
 *
 */
Map workflow(def input) throws Exception {
    //OSM workflow parameters
    Map parameters = null
    if (input) {
        if (input instanceof String) {
            //Check if it's a path to a file
            def configFile = new File(input)
            if (!configFile.isFile()) {
                throw new Exception("The configuration file doesn't exist")
            }
            if (!FileUtilities.isExtensionWellFormated(configFile, "json")) {
                throw new Exception("The configuration file must be a json file")
            }
            parameters = Geoindicators.WorkflowUtilities.readJSON(configFile)
        } else if (input instanceof Map) {
            parameters = input
        }
    } else {
        throw new Exception("The input parameters cannot be null or empty.\n Please set a path to a configuration file or " +
                "a map with all required parameters")
    }
    if (!parameters) {
        throw new Exception("Wrong input parameters")
    }

    debug "Reading file parameters"
    debug parameters.get("description")
    def inputParameters = parameters.get("input")
    def outputParameter = parameters.get("output")
    //Default H2GIS database properties
    def databaseFolder = System.getProperty("java.io.tmpdir")
    def databaseName = "osm" + UUID.randomUUID().toString().replaceAll("-", "_")
    def databasePath = databaseFolder + File.separator + databaseName
    def h2gis_properties = ["databaseName": databasePath, "user": "sa", "password": ""]
    def delete_h2gis = true
    def geoclimatedb = parameters.get("geoclimatedb")
    if (geoclimatedb) {
        def h2gis_folder = geoclimatedb.get("folder")
        if (h2gis_folder) {
            File tmp_folder_db = new File(h2gis_folder)
            if (!tmp_folder_db.exists()) {
                if (!tmp_folder_db.mkdir()) {
                    h2gis_folder = null
                    throw new Exception("You don't have permission to write in the folder $h2gis_folder \n" +
                            "Please check the folder.")
                }
            } else if (!tmp_folder_db.isDirectory()) {
                throw new Exception("Invalid output folder $h2gis_folder.")
            }
            databaseFolder = h2gis_folder
        }
        databasePath = databaseFolder + File.separator + databaseName
        def h2gis_name = geoclimatedb.get("name")
        if (h2gis_name) {
            def dbName = h2gis_name.split(";")
            databaseName = dbName[0]
            databasePath = databaseFolder + File.separator + h2gis_name
        }
        def delete_h2gis_db = geoclimatedb.get("delete")
        if (delete_h2gis_db == null) {
            delete_h2gis = true
        } else if (delete_h2gis_db instanceof String) {
            delete_h2gis = true
            if (delete_h2gis_db.equalsIgnoreCase("false")) {
                delete_h2gis = false
            }
        } else if (delete_h2gis_db instanceof Boolean) {
            delete_h2gis = delete_h2gis_db
        }
        if (databasePath) {
            h2gis_properties = ["databaseName": databasePath, "user": "sa", "password": ""]
        }
    }
    if (!inputParameters) {
        throw new Exception("Cannot find any input parameters.")
    }

    //Check the locations
    def locations = checkLocations(inputParameters.locations)

    def downloadAllOSMData = inputParameters.get("all")

    if (!downloadAllOSMData) {
        downloadAllOSMData = true
    } else if (!downloadAllOSMData in Boolean) {
        throw new Exception("The all parameter must be a boolean value")
    }

    def osm_date = inputParameters.get("date")

    def osm_size_area = inputParameters.get("area")

    if (!osm_size_area) {
        //Default size in km²
        osm_size_area = 1000
    } else if (osm_size_area < 0) {
        throw new Exception("The area of the bounding box to be extracted from OSM must be greater than 0 km²")
    }
    def overpass_timeout = inputParameters.get("timeout")

    def overpass_maxsize = inputParameters.get("maxsize")


    //Change the endpoint to get the overpass data, or use default list
    def overpass_endpoints = inputParameters.get("endpoint") ?: OVERPASS_DEFAULT_ENDPOINTS
    OSMTools.Utilities.setOverpassEndpoints(overpass_endpoints instanceof Collection ? overpass_endpoints : [overpass_endpoints])

    def deleteOSMFile = inputParameters.get("delete")
    if (!deleteOSMFile) {
        deleteOSMFile = false
    } else if (!Boolean.valueOf(deleteOSMFile)) {
        throw new Exception("The delete option must be false or true")
    }

    def outputWorkflowTableNames = ["building_indicators",
                                    "block_indicators",
                                    "rsu_indicators",
                                    "rsu_lcz",
                                    "zone",
                                    "building",
                                    "road",
                                    "rail",
                                    "water",
                                    "vegetation",
                                    "impervious",
                                    "urban_areas",
                                    "rsu_utrf_area",
                                    "rsu_utrf_floor_area",
                                    "building_utrf",
                                    "grid_indicators",
                                    "sea_land_mask",
                                    "building_updated",
                                    "road_traffic",
                                    "ground_acoustic",
                                    "urban_sprawl_areas",
                                    "urban_cool_areas",
                                    "grid_target",
                                    "zone_extended"]

    //Get processing parameters
    def processing_parameters = extractProcessingParameters(parameters.get("parameters"))
    if (!processing_parameters) {
        throw new Exception("Invalid processing parameters")
    }

    def outputDatasource
    def outputTables
    Map excluded_output_db_columns=[:]
    def file_outputFolder
    def outputFileTables
    String outputFileFormat
    def outputSRID
    def deleteOutputData
    String domain ="zone"
    if (outputParameter) {
        def outputDataBase = outputParameter.get("database")
        def outputFolder = outputParameter.get("folder")
        deleteOutputData = outputParameter.get("delete")
        if (!deleteOutputData) {
            deleteOutputData = true
        } else if (!deleteOutputData in Boolean) {
            throw new Exception("The delete parameter must be a boolean value")
        }
        outputSRID = outputParameter.get("srid")
        if (outputSRID && outputSRID <= 0) {
            throw new Exception("The output srid must be greater or equal than 0")
        }
        def domainTmp = outputParameter.get("domain")
        if (domainTmp!=null && domainTmp instanceof String && domain.toLowerCase() in["zone", "zone_extended"]) {
            domain=domainTmp.toLowerCase()
        }

        if (outputFolder) {
            //Check if we can write in the output folder
            def outputFiles = Geoindicators.WorkflowUtilities.buildOutputFolderParameters(outputFolder, outputWorkflowTableNames)
            outputFileTables = outputFiles.tables
            outputFileFormat = outputFiles.format
            //Check if we can write in the output folder
            file_outputFolder = new File(outputFiles.path)
            if (!file_outputFolder.exists()) {
                if (file_outputFolder.mkdir()) {
                    file_outputFolder = null
                    throw new Exception("You don't have permission to write in the folder $outputFolder \n" +
                            "Please check the folder.".toString())
                }
            } else if (!file_outputFolder.isDirectory()) {
                throw new Exception("Invalid output folder $file_outputFolder.".toString())
            }
        }
        if (outputDataBase) {
            //Check the conditions to store the results a database
            def outputDataBaseData = Geoindicators.WorkflowUtilities.buildOutputDBParameters(outputDataBase, outputDataBase.tables, outputWorkflowTableNames)
            outputDatasource = outputDataBaseData.datasource
            outputTables = outputDataBaseData.tables
            outputDataBase.excluded_columns.collect{excluded_output_db_columns.put(it.key.toLowerCase(), it.value*.toUpperCase())}
        }
    }

    if (locations && locations in Collection) {
        def h2gis_datasource = H2GIS.open(h2gis_properties)
        if (!h2gis_datasource) {
            throw new Exception("Cannot load the local H2GIS database to run Geoclimate")
        }
        try {
        Map osmprocessing = osm_processing(h2gis_datasource, processing_parameters , locations.findAll { it }, file_outputFolder, outputFileTables,
                outputDatasource, outputTables, outputSRID, downloadAllOSMData, deleteOutputData, deleteOSMFile, osm_size_area,
                overpass_timeout, overpass_maxsize, osm_date, databaseFolder,
                excluded_output_db_columns, domain, outputFileFormat)
        if (delete_h2gis) {
                h2gis_datasource.deleteClose()
        }
            return osmprocessing
        }catch (Exception ex){
            throw new Exception("Invalid  OSM area from $locations.\n" + ex.getMessage().toString())
        }
    } else {
        throw new Exception("Invalid  OSM area from $locations".toString())
    }
}

/**
 * Process to extract the OSM data, build the GIS layers and run the Geoclimate algorithms
 *
 * @param h2gis_datasource the local H2GIS database
 * @param processing_parameters the geoclimate chain parameters
 * @param id_zones a list of id zones to process
 * @param outputFolder folder to store the files, null otherwise
 * @param ouputTableFiles the name of the tables that will be saved
 * @param output_datasource a connexion to a database to save the results
 * @param outputTableNames the name of the tables in the output_datasource to save the results
 * @param bbox_size the size of OSM BBox in km²
 * @param overpass_timeout This parameter indicates the maximum allowed runtime for the query in seconds, as expected by the user.
 * @param overpass_maxsize This parameter indicates the maximum allowed memory for the query in bytes RAM on the server, as expected by the user.
 * @param databaseFolder output database folder path for the internal H2GIS db
 * @param excluded_columns list of columns to exclude for each table saved in a database
 * @param domain set zone to use the original bbox or zone_extended to use the bbox plus a distance
 * @param outputFileFormat format used to save the result in tables
 * @return the identifier of the zone and the list of the output tables computed and stored in the local database for this zone
 */
Map osm_processing(JdbcDataSource h2gis_datasource, def processing_parameters, def id_zones,
                   File outputFolder, def ouputTableFiles, def output_datasource, def outputTableNames,
                   def outputSRID, def downloadAllOSMData,
                   def deleteOutputData, def deleteOSMFile,
                   def bbox_size,
                   def overpass_timeout, def overpass_maxsize, def overpass_date, String databaseFolder,
                   Map excluded_columns, String  domain, String outputFileFormat) throws Exception {
    //Store the zone identifier and the names of the tables
    def outputTableNamesResult = [:]
    int nbAreas = id_zones.size()
    info "$nbAreas osm areas will be processed"
    id_zones.eachWithIndex { id_zone, index ->
        if(!(id_zone in String) && !(id_zone in Collection)){
            throw new Exception("The location value must be a text or a collection of coordinates. " +
                    "Invalid location : $id_zone".toString())
        }
        if (id_zone in Collection) {
            if (id_zone.size() == 3) {
                info "Processing the area ${index + 1}/$nbAreas defined by the point ${id_zone[0]}, ${id_zone[1]} and the distance ${id_zone[2]} m"
            } else {
                info "Processing the area ${index + 1}/$nbAreas defined by the bbox : ${id_zone.join(', ')}"
            }
        } else {
            info "Processing the area ${index + 1}/$nbAreas : $id_zone"
        }
        //Store the current OSM zone can be null
        Geometry osm_zone_geometry = null
        try {
            //Extract the zone table and read its SRID
            def zones = extractOSMZone(h2gis_datasource, id_zone, processing_parameters.distance, bbox_size)
            if (zones) {
                osm_zone_geometry = zones.osm_geometry
                id_zone = id_zone in Collection ? id_zone.join('_') : id_zone
                def utm_zone_table = zones.utm_zone_table
                def utm_extended_bbox_table = zones.utm_extended_bbox_table
                def utm_zone_geometry =  zones.utm_zone_geometry
                def srid = zones.utm_srid
                def reproject = false
                if (outputSRID) {
                    if (outputSRID != srid) {
                        reproject = true
                    }
                } else {
                    outputSRID = srid
                }
                //Prepare OSM extraction from the osm_envelope_extented
                def osm_date = ""
                if (overpass_date) {
                    osm_date = "[date:\"$overpass_date\"]"
                }
                def timeout = ""
                if (overpass_timeout) {
                    timeout="[timeout:$overpass_timeout]"
                }
                def maxsize =""
                if(overpass_maxsize){
                    maxsize="[maxsize:$overpass_maxsize]"
                }
                def query = "$timeout$maxsize$osm_date" + OSMTools.Utilities.buildOSMQuery(zones.osm_envelope_extented, null, OSMElement.NODE, OSMElement.WAY, OSMElement.RELATION)

                if (downloadAllOSMData) {
                    //Create a custom OSM query to download all requiered data. It will take more time and resources
                    //because much more OSM elements will be returned
                    def keysValues = ["building", "railway", "amenity",
                                      "leisure", "highway", "natural",
                                      "landuse", "landcover",
                                      "vegetation", "waterway", "area", "aeroway", "area:aeroway", "tourism", "sport", "power"]
                    query = "$timeout$maxsize$osm_date" + OSMTools.Utilities.buildOSMQueryWithAllData(zones.osm_envelope_extented, keysValues, OSMElement.NODE, OSMElement.WAY, OSMElement.RELATION)
                }
                def extract = OSMTools.Loader.extract(query)
                //We must build the GIS layers on the extended bbox area
                Geometry utm_extented_geom = h2gis_datasource.getExtent(utm_extended_bbox_table)
                utm_extented_geom.setSRID(srid)
                Map gisLayersResults = OSM.InputDataLoading.createGISLayers(h2gis_datasource, extract, utm_extented_geom, srid)
                if (deleteOSMFile) {
                    if (new File(extract).delete()) {
                        debug "The osm file ${extract}has been deleted"
                    }
                }

                def start = System.currentTimeMillis()

                def rsu_indicators_params = processing_parameters.rsu_indicators
                def grid_indicators_params = processing_parameters.grid_indicators
                def road_traffic = processing_parameters.road_traffic

                info "Formating OSM GIS layers"
                //Format urban areas
                String urbanAreasTable = OSM.InputDataFormatting.formatUrbanAreas(h2gis_datasource, gisLayersResults.urban_areas, utm_extended_bbox_table)

                info "Urban areas formatted"
                /*
                 * Do not filter the data when formatting because the job is already done when extracting osm data                     *
                 */
                Map formatBuilding = OSM.InputDataFormatting.formatBuildingLayer(
                        h2gis_datasource, gisLayersResults.building,
                        utm_extended_bbox_table, urbanAreasTable,
                        processing_parameters.hLevMin)

                info "Building formatted"
                def buildingTableName = formatBuilding.building
                def buildingEstimateTableName = formatBuilding.building_updated

                String railTableName = OSM.InputDataFormatting.formatRailsLayer(h2gis_datasource, gisLayersResults.rail, utm_extended_bbox_table)

                info "Rail formatted"

                String vegetationTableName = OSM.InputDataFormatting.formatVegetationLayer(h2gis_datasource, gisLayersResults.vegetation, utm_extended_bbox_table)

                info "Vegetation formatted"

                String hydrographicTableName = OSM.InputDataFormatting.formatWaterLayer(
                        h2gis_datasource, gisLayersResults.water,
                        utm_extended_bbox_table)

                info "Water formatted"

                String imperviousTableName = OSM.InputDataFormatting.formatImperviousLayer(
                        h2gis_datasource, gisLayersResults.impervious, utm_extended_bbox_table)

                info "Impervious formatted"

                //Sea/Land mask
                String seaLandMaskTableName = OSM.InputDataFormatting.formatSeaLandMask(
                        h2gis_datasource, gisLayersResults.coastline, utm_extended_bbox_table, hydrographicTableName)

                info "Sea/Land formatted"

                if (h2gis_datasource.getRowCount(seaLandMaskTableName) > 0) {
                    //Select the water and sea features
                    h2gis_datasource.execute """Drop table if exists $hydrographicTableName;
                    CREATE TABLE $hydrographicTableName 
                            as select   the_geom, 
                                        id as id_water, 
                                        False AS intermittent,
                                        cast(0 as integer) as zindex, 
                                        type 
                            from $seaLandMaskTableName where type in ('water', 'sea') """.toString()
                }

                //Format road
                String roadTableName = OSM.InputDataFormatting.formatRoadLayer(
                        h2gis_datasource, gisLayersResults.road,
                        utm_extended_bbox_table)

                info "Road formatted"

                info "All layers have been formatted"

                //Drop the intermediate GIS layers
                h2gis_datasource.dropTable(gisLayersResults.values().toArray(new String[0]))

                //Add the GIS layers to the list of results
                def results = [:]
                results.put("zone", utm_zone_table)
                results.put("zone_extended", utm_extended_bbox_table)
                results.put("road", roadTableName)
                results.put("rail", railTableName)
                results.put("water", hydrographicTableName)
                results.put("vegetation", vegetationTableName)
                results.put("impervious", imperviousTableName)
                results.put("urban_areas", urbanAreasTable)
                results.put("building", buildingTableName)
                results.put("sea_land_mask", seaLandMaskTableName)
                results.put("building_updated", buildingEstimateTableName)

                //Compute traffic flow
                if (road_traffic) {
                    String format_traffic = Geoindicators.RoadIndicators.build_road_traffic(h2gis_datasource, roadTableName)
                    results.put("road_traffic", format_traffic)
                }

                def outputZoneGeometry
                if(domain =="zone_extended") {
                    outputZoneGeometry = h2gis_datasource.getExtent(utm_extended_bbox_table)
                }else{
                    outputZoneGeometry = h2gis_datasource.firstRow("select st_union(st_accum(the_geom)) as the_geom from $utm_zone_table").the_geom
                }

                //Compute the RSU indicators
                if (rsu_indicators_params.indicatorUse) {
                    String estimateHeight = rsu_indicators_params."estimateHeight" ? "BUILDING_HEIGHT_OSM_RF_2_2.model" : ""
                    rsu_indicators_params.put("utrfModelName", "UTRF_OSM_RF_2_2.model")
                    rsu_indicators_params.put("buildingHeightModelName", estimateHeight)
                    rsu_indicators_params.clip= domain=="zone_extended"?false:true
                    Map geoIndicators = Geoindicators.WorkflowGeoIndicators.computeAllGeoIndicators(
                            h2gis_datasource, utm_zone_table, utm_extended_bbox_table,
                            buildingTableName, roadTableName,
                            railTableName, vegetationTableName,
                            hydrographicTableName, imperviousTableName,
                            buildingEstimateTableName,
                            seaLandMaskTableName,
                            urbanAreasTable, "",
                            rsu_indicators_params,
                            processing_parameters.prefixName)
                    results.putAll(geoIndicators)
                    //We must compute the stats at the end of the process
                    Geoindicators.WorkflowGeoIndicators.computeZoneStats(h2gis_datasource, results.zone,
                            results.building_indicators, results.block_indicators, results.rsu_indicators, start, results.nb_building_updated)
                }
                def noise_indicators = processing_parameters.noise_indicators
                if (noise_indicators) {
                    if (noise_indicators.ground_acoustic) {
                        def outputTable = Geoindicators.SpatialUnits.createGrid(h2gis_datasource, outputZoneGeometry, 200, 200)
                        String ground_acoustic = Geoindicators.NoiseIndicators.groundAcousticAbsorption(h2gis_datasource, outputTable, "id_grid",
                                results.building, roadTableName, hydrographicTableName,
                                vegetationTableName, imperviousTableName)
                        if (ground_acoustic) {
                            results.put("ground_acoustic", ground_acoustic)
                        }
                        h2gis_datasource.execute("DROP TABLE IF EXISTS $outputTable")

                    }
                }
                //Default
                def outputGrid = "fgb"
                if (grid_indicators_params) {
                    info("Start computing grid_indicators")
                    outputGrid = grid_indicators_params.output
                    int x_size = grid_indicators_params.x_size
                    int y_size = grid_indicators_params.y_size
                    boolean rowCol = grid_indicators_params.rowCol ?: false
                    double angle = grid_indicators_params.angle ?: 0
                    def grid_zone
                    if(grid_indicators_params.domain=="zone_extended") { //Must the forced due to the zone parameter
                        grid_zone = h2gis_datasource.getExtent(utm_extended_bbox_table)
                    }else if(grid_indicators_params.domain==null && domain=="zone_extended"){
                        grid_zone = h2gis_datasource.getExtent(utm_extended_bbox_table)
                    }else{
                        //Use the convexhull, otherwise a rotated grid is larger than necessary
                        grid_zone = Geoindicators.WorkflowGeoIndicators.getConvexHull(h2gis_datasource, utm_zone_table)
                    }

                    // Define the priorities and superposition for land fraction (for grid indicators)
                    def land_priorities_grid = Geoindicators.WorkflowGeoIndicators.getSurfacePriorities()
                    def land_superposition_grid = Geoindicators.WorkflowGeoIndicators.getSurfaceSuperpositions()

                    String grid = Geoindicators.WorkflowGeoIndicators.createGrid(h2gis_datasource, grid_zone,
                            x_size, y_size, srid, rowCol, angle)
                    //Real size of the cells in meters (x_size and y_size are numbers of columns and rows when rowCol is true)
                    def cellSize = grid ? Geoindicators.WorkflowGeoIndicators.getGridCellSize(h2gis_datasource, grid) : null
                    float cell_x_size = cellSize ? cellSize.x_size : x_size
                    float cell_y_size = cellSize ? cellSize.y_size : y_size
                    if (outputGrid == "asc" && Math.abs(cell_x_size - cell_y_size) > 1e-6 * Math.max(cell_x_size, cell_y_size)) {
                        warn "The grid cells are not square (${cell_x_size} x ${cell_y_size} m). The ASCII grid output will use the y size as cell size"
                    }
                    String rasterizedIndicators = Geoindicators.WorkflowGeoIndicators.rasterizeIndicators(h2gis_datasource, grid,
                            grid_indicators_params.indicators,
                            land_superposition_grid, land_priorities_grid,
                            Geoindicators.WorkflowGeoIndicators.getBuildHeightListLayersBottom(),
                            results.building, roadTableName,results.rail, vegetationTableName,
                            hydrographicTableName, imperviousTableName,
                            results.rsu_lcz,
                            results.rsu_utrf_area,
                            results.rsu_utrf_floor_area,
                            seaLandMaskTableName,
                            processing_parameters.prefixName)
                    if (rasterizedIndicators) {
                        h2gis_datasource.dropTable(grid)
                        results.put("grid_indicators", rasterizedIndicators)
                        def sprawl_indic = Geoindicators.WorkflowGeoIndicators.sprawlIndicators(h2gis_datasource, rasterizedIndicators, "id_grid", grid_indicators_params.indicators,
                                Math.max(cell_x_size, cell_y_size))
                        if (sprawl_indic && sprawl_indic.urban_sprawl_areas) {
                            results.put("urban_sprawl_areas", sprawl_indic.urban_sprawl_areas)
                            if (sprawl_indic.urban_cool_areas) {
                                results.put("urban_cool_areas", sprawl_indic.urban_cool_areas)
                            }
                            results.put("grid_indicators", sprawl_indic.grid_indicators)
                        }
                        //We must transform the grid_indicators to produce the target land input
                        if(rsu_indicators_params.indicatorUse.contains("TARGET")){
                            results.put("grid_target", Geoindicators.GridIndicators.formatGrid4Target(h2gis_datasource, rasterizedIndicators,
                                    cell_x_size, land_superposition_grid))
                        }
                        info("End computing grid_indicators")
                    }
                }

                if (outputFolder && ouputTableFiles) {
                    saveOutputFiles(h2gis_datasource, id_zone, results, ouputTableFiles, outputFolder, "osm_",
                            outputSRID, reproject, deleteOutputData, outputGrid, outputZoneGeometry, outputFileFormat)
                }
                if (output_datasource) {
                    saveTablesInDatabase(output_datasource, h2gis_datasource, outputTableNames,
                            results, id_zone, srid, outputSRID, reproject, excluded_columns,outputZoneGeometry)
                }
                outputTableNamesResult.put(Geoindicators.WorkflowUtilities.formatLocation(id_zone), results.findAll { it.value != null })
                h2gis_datasource.dropTable(Geoindicators.getCachedTableNames())
            }
        } catch (Exception e) {
            saveLogZoneTable(h2gis_datasource, databaseFolder, Geoindicators.WorkflowUtilities.formatLocation(id_zone), osm_zone_geometry, e.getLocalizedMessage())
            //eat the exception and process other zone
            warn("The zone $id_zone has not been processed. \nCause :  \n${e.getLocalizedMessage()}")
        }
    }
    if (outputTableNamesResult) {
        return outputTableNamesResult
    }
}

/**
 * Method to log message in a table
 * @param dataSource
 * @param logTableZones
 * @param id_zone
 * @param osm_geometry
 * @param message
 * @throws Exception
 */
void saveLogZoneTable(JdbcDataSource dataSource, String databaseFolder, def id_zone, Geometry osm_geometry, String message) throws Exception {
    def logTableZones = postfix("log_zones")
    //Create the table to log on the processed zone
    dataSource.execute("""DROP TABLE IF EXISTS $logTableZones;
            CREATE TABLE $logTableZones (the_geom GEOMETRY(GEOMETRY, 4326), 
            location VARCHAR, info VARCHAR, version  VARCHAR, build_number VARCHAR);""")
    if (osm_geometry == null) {
        dataSource.execute("""INSERT INTO $logTableZones 
                    VALUES(null,'$id_zone', '${message.replace("'","''")}', 
                            '${Geoindicators.version()}',
                            '${Geoindicators.buildNumber()}')""")
    } else {
        dataSource.execute("""INSERT INTO $logTableZones 
                    VALUES(st_geomfromtext('${osm_geometry}',4326) ,'$id_zone', '${message.replace("'","''")}', 
                            '${Geoindicators.version()}',
                            '${Geoindicators.buildNumber()}')""")
    }
    dataSource.save(logTableZones, databaseFolder + File.separator + "log_zones_" + id_zone + ".fgb", true)
}

/**
 * Extract the OSM zone and its envelope area from Nominatim API
 *
 * @param datasource a connexion to the local H2GIS database
 * @param zoneToExtract the osm filter : place or bbox
 * @param distance to expand the OSM bbox
 * @return
 * utm_zone_table the geometries that represents the processed zone in UTM coordinate system
 * utm_extended_bbox_table the envelope of the zone to be processed extended by a distance in UTM coordinate system
 * osm_envelope_extented the bbox used to query overpass in lat/lon
 * osm_geometry the geometry that represents the processed zone in lat/lon
 * utm_srid the UTM srid code
 */
def extractOSMZone(def datasource, def zoneToExtract, def distance, def bbox_size) throws Exception {
    def outputZoneTable = "ZONE_${UUID.randomUUID().toString().replaceAll("-", "_")}".toString()
    def outputZoneEnvelopeTable = "ZONE_ENVELOPE_${UUID.randomUUID().toString().replaceAll("-", "_")}".toString()
    if (zoneToExtract) {
        def GEOMETRY_TYPE = "GEOMETRY"
        Geometry geom = OSMTools.Utilities.getArea(zoneToExtract)
        if (!geom) {
            throw new Exception("Cannot find an area from the location ${zoneToExtract}".toString())
        }
        if (geom instanceof Polygon) {
            GEOMETRY_TYPE = "POLYGON"
        } else if (geom instanceof MultiPolygon) {
            GEOMETRY_TYPE = "MULTIPOLYGON"
        } else {
            throw new Exception("Invalid geometry to extract the OSM data ${geom.getGeometryType()}".toString())
        }

        /**
         * Create the OSM BBOX to be extracted
         * Expand it with a distance in meters
         */
        def lat_lon_bbox_extended = GeographyUtilities.expandEnvelopeByMeters(geom.getEnvelopeInternal(), distance)

        //Find the best utm zone
        //Reproject the geometry and its envelope to the UTM zone
        def con = datasource.getConnection()
        def interiorPoint = lat_lon_bbox_extended.centre()
        def epsg = GeographyUtilities.getSRID(con, interiorPoint.y as float, interiorPoint.x as float)
        def source_geom_utm = ST_Transform.ST_Transform(con, geom, epsg)

        //Check the size of the bbox
        double inputBBOXSize = source_geom_utm.getEnvelopeInternal().getArea() / 1.0E+6
        if (inputBBOXSize >= bbox_size) {
            throw new Exception("The size of the OSM BBOX ($inputBBOXSize) is greated than the limit : ${bbox_size} in km².\n" +
                    "Please increase the area parameter if you want to skip this limit.".toString())
        }
        def lat_lon_bbox_geom_extended = geom.getFactory().toGeometry(lat_lon_bbox_extended)
        lat_lon_bbox_geom_extended.setSRID(4326)

        datasource.execute """drop table if exists ${outputZoneTable}; 
        create table ${outputZoneTable} (the_geom GEOMETRY(${GEOMETRY_TYPE}, $epsg), ID_ZONE VARCHAR);
        INSERT INTO ${outputZoneTable} VALUES (ST_GEOMFROMTEXT('${source_geom_utm.toString()}', ${epsg}), '${Geoindicators.WorkflowUtilities.formatLocation(zoneToExtract)}');""".toString()

        datasource.execute """drop table if exists ${outputZoneEnvelopeTable}; 
         create table ${outputZoneEnvelopeTable} (the_geom GEOMETRY(POLYGON, $epsg), ID_ZONE VARCHAR);
        INSERT INTO ${outputZoneEnvelopeTable} VALUES (ST_GEOMFROMTEXT('${ST_Transform.ST_Transform(con, lat_lon_bbox_geom_extended, epsg).toString()}',${epsg}), '${Geoindicators.WorkflowUtilities.formatLocation(zoneToExtract)}');
        """.toString()

        return ["utm_zone_table"         : outputZoneTable,
                "utm_extended_bbox_table": outputZoneEnvelopeTable,
                "osm_envelope_extented"  : lat_lon_bbox_extended,
                "osm_geometry"           : geom,
                "utm_srid"               : epsg,
                "utm_zone_geometry"        : source_geom_utm
        ]
    } else {
        throw new Exception("The zone to extract cannot be null or empty")
    }
}


/**
 * Read the file parameters and create a new map of parameters
 * The map of parameters is initialized with default values
 *
 * @param processing_parameters the file parameters
 * @return a filled map of parameters
 */
def extractProcessingParameters(def processing_parameters) throws Exception {
    def defaultParameters = [distance: 200f, prefixName: "",
                             hLevMin : 3]
    def rsu_indicators_default = [indicatorUse       : [],
                                  svfSimplified      : true,
                                  rsu_clean          : null,
                                  surface_vegetation : 10000f,
                                  surface_hydro      : 2500f,
                                  surface_urban_areas: 10f,
                                  snappingTolerance  : 0.01f,
                                  hole_max_area      : 5000f,
                                  hole_max_water_fraction: 0.9f,
                                  mapOfWeights       : ["sky_view_factor"             : 4,
                                                        "aspect_ratio"                : 3,
                                                        "building_surface_fraction"   : 8,
                                                        "impervious_surface_fraction" : 0,
                                                        "pervious_surface_fraction"   : 0,
                                                        "height_of_roughness_elements": 6,
                                                        "terrain_roughness_length"    : 0.5],
                                  estimateHeight     : true,
                                  utrfModelName      : "UTRF_OSM_RF_2_2.model"]
    defaultParameters.put("rsu_indicators", rsu_indicators_default)

    if (processing_parameters) {
        Float distanceP = Geoindicators.DataUtils.asFloat(processing_parameters.distance)
        if (distanceP!=null) {
            defaultParameters.distance = distanceP
        }

        def prefixNameP = processing_parameters.prefixName as String
        if (prefixNameP !=null) {
            defaultParameters.prefixName = prefixNameP
        }

        def hLevMinP = Geoindicators.DataUtils.asInteger(processing_parameters.hLevMin)
        if (hLevMinP !=null) {
            defaultParameters.hLevMin = hLevMinP
        }

        //Check for rsu indicators
        def rsu_indicators = processing_parameters.rsu_indicators
        def target_grid_indicators =false
        if (rsu_indicators) {
            def indicatorUseP = rsu_indicators.indicatorUse*.toUpperCase()
            if (indicatorUseP && indicatorUseP in List) {
                def allowed_rsu_indicators = ["LCZ", "UTRF", "TEB", "TARGET"]
                def allowedOutputRSUIndicators = allowed_rsu_indicators.intersect(indicatorUseP)
                if (allowedOutputRSUIndicators) {
                    //We must update the grid indicators for TARGET schema
                    if(indicatorUseP.contains("TARGET")){
                        target_grid_indicators = true
                    }
                    rsu_indicators_default.indicatorUse = indicatorUseP
                } else {
                    throw new Exception("Please set a valid list of RSU indicator names in ${allowedOutputRSUIndicators}".toString())
                }
            } else {
                rsu_indicators_default.indicatorUse = []
            }
            def snappingToleranceP = Geoindicators.DataUtils.asFloat(rsu_indicators.snappingTolerance)
            if (snappingToleranceP!=null) {
                rsu_indicators_default.snappingTolerance = (Float) snappingToleranceP
            }
            Float surface_vegetationP = Geoindicators.DataUtils.asFloat(rsu_indicators.surface_vegetation)
            if (surface_vegetationP!=null) {
                rsu_indicators_default.surface_vegetation =  surface_vegetationP
            }
            Float surface_hydroP = Geoindicators.DataUtils.asFloat(rsu_indicators.surface_hydro)
            if (surface_hydroP!=null) {
                rsu_indicators_default.surface_hydro = surface_hydroP
            }
            Float surface_urbanAreasP = Geoindicators.DataUtils.asFloat(rsu_indicators.surface_urban_areas)
            if (surface_urbanAreasP!=null) {
                rsu_indicators_default.surface_urban_areas = surface_urbanAreasP
            }

            def hole_max_areaP = Geoindicators.DataUtils.asFloat(rsu_indicators.hole_max_area)
            if (hole_max_areaP!=null) {
                if (hole_max_areaP < 0) {
                    throw new Exception("The hole_max_area parameter must be greater than or equal to 0")
                }
                rsu_indicators_default.hole_max_area = hole_max_areaP
            }
            def hole_max_water_fractionP = Geoindicators.DataUtils.asFloat(rsu_indicators.hole_max_water_fraction)
            if (hole_max_water_fractionP!=null) {
                if (hole_max_water_fractionP < 0 || hole_max_water_fractionP > 1) {
                    throw new Exception("The hole_max_water_fraction parameter must be between 0 and 1")
                }
                rsu_indicators_default.hole_max_water_fraction = hole_max_water_fractionP
            }

            def rsu_cleanP = rsu_indicators.rsu_clean
            if (rsu_cleanP) {
                def allowed_rsu_clean = ["removeNarrowRSU"]
                if (rsu_cleanP in allowed_rsu_clean) {
                    rsu_indicators_default.rsu_clean = rsu_cleanP
                } else {
                    throw new Exception("Please set a valid rsu_clean method in ${allowed_rsu_clean}".toString())
                }
            }

            def svfSimplifiedP = Geoindicators.DataUtils.asBoolean(rsu_indicators.svfSimplified)
            if (svfSimplifiedP!=null) {
                rsu_indicators_default.svfSimplified = svfSimplifiedP
            }
            def estimateHeight = Geoindicators.DataUtils.asBoolean(rsu_indicators.estimateHeight)
            if (estimateHeight!=null) {
                rsu_indicators_default.estimateHeight = estimateHeight
            }
            def mapOfWeightsP = rsu_indicators.mapOfWeights
            if (mapOfWeightsP && mapOfWeightsP in Map) {
                Map defaultmapOfWeights = rsu_indicators_default.mapOfWeights
                if ((defaultmapOfWeights + mapOfWeightsP).size() != defaultmapOfWeights.size()) {
                    throw new Exception(("The number of mapOfWeights parameters must contain exactly the parameters ${defaultmapOfWeights.keySet().join(",")}".toString()))
                } else {
                    rsu_indicators_default.mapOfWeights = mapOfWeightsP
                }
            }
        } else {
            rsu_indicators = rsu_indicators_default
        }

        //Check for grid indicators
        def grid_indicators = processing_parameters.grid_indicators
        if(target_grid_indicators && !grid_indicators){
            def grid_indicators_tmp = [
                    "x_size"    : 100,
                    "y_size"    : 100,
                    "output"    : "fgb",
                    "rowCol"    : false, //x_size and y_size are cell sizes in meters
                    "angle"     : 0,
                    "indicators": ["LAND_TYPE_FRACTION",
                                    "BUILDING_HEIGHT",
                                    "STREET_WIDTH"]
            ]
            defaultParameters.put("grid_indicators", grid_indicators_tmp)
        }
        else if (grid_indicators) {
            def x_size = grid_indicators.x_size
            def y_size = grid_indicators.y_size
            def list_indicators = grid_indicators.indicators
            if (x_size && y_size) {
                if (x_size <= 0 || y_size <= 0) {
                    throw new Exception("Invalid grid size padding. Must be greater that 0")
                }
                if (!list_indicators) {
                    throw new Exception("The list of indicator names cannot be null or empty")
                }
                def allowed_grid_indicators = ["LAND_TYPE_FRACTION", "BUILDING_HEIGHT", "BUILDING_TYPE_FRACTION",
                                               "UTRF_AREA_FRACTION", "UTRF_FLOOR_AREA_FRACTION",
                                               "LCZ_FRACTION", "LCZ_PRIMARY", "FREE_EXTERNAL_FACADE_DENSITY",
                                               "BUILDING_HEIGHT_WEIGHTED", "BUILDING_SURFACE_DENSITY", "BUILDING_HEIGHT_DISTRIBUTION",
                                               "FRONTAL_AREA_INDEX", "SEA_LAND_FRACTION", "ASPECT_RATIO", "SVF",
                                               "HEIGHT_OF_ROUGHNESS_ELEMENTS", "TERRAIN_ROUGHNESS", "PROJECTED_FACADE_DENSITY_DIR", "URBAN_SPRAWL_AREAS",
                                               "URBAN_SPRAWL_DISTANCES", "URBAN_SPRAWL_COOL_DISTANCES","STREET_WIDTH",
                                               "BUILDING_DIRECTION", "BUILDING_NUMBER"]
                list_indicators = list_indicators.collect { it.toString().trim().toUpperCase() }.unique()
                def allowedOutputIndicators = list_indicators.findAll{
                    it.startsWith("COUNT_WARM_") || allowed_grid_indicators.contains(it)
                }

                if (allowedOutputIndicators) {
                    //Update the RSU indicators list according the grid indicators
                    list_indicators.each { val ->
                        if (val.trim().toUpperCase() in ["LCZ_FRACTION", "LCZ_PRIMARY"]) {
                            rsu_indicators.indicatorUse << "LCZ"
                        } else if (val.trim().toUpperCase() in ["UTRF_AREA_FRACTION", "UTRF_FLOOR_AREA_FRACTION"]) {
                            rsu_indicators.indicatorUse << "UTRF"
                        }
                    }
                    //Update the GRID indicators list if TARGET output is specified
                    if(target_grid_indicators){
                        allowedOutputIndicators.addAll(["LAND_TYPE_FRACTION",
                                                        "BUILDING_HEIGHT_WEIGHTED",
                                                        "STREET_WIDTH"])
                    }

                    def grid_rowCol = Geoindicators.DataUtils.asBoolean(grid_indicators.rowCol) ?: false
                    def grid_angle = 0f
                    if (grid_indicators.angle != null) {
                        grid_angle = Geoindicators.DataUtils.asFloat(grid_indicators.angle)
                        if (grid_angle == null || grid_angle.isNaN() || grid_angle.isInfinite()) {
                            throw new Exception("The grid angle must be a number expressed in degrees")
                        }
                    }
                    boolean rotated = Math.abs(Math.IEEEremainder(grid_angle, 360d)) > 0

                    if (target_grid_indicators) {
                        if (grid_rowCol) {
                            throw new Exception("TARGET model needs a cell size in meters. Please set rowCol to false")
                        }
                        if (x_size != y_size) {
                            throw new Exception("TARGET model supports only regular grid. Please set the same x and y resolutions")
                        }
                    }

                    def grid_indicators_tmp = [
                            "x_size"    : x_size,
                            "y_size"    : y_size,
                            "output"    : "fgb",
                            "rowCol"    : grid_rowCol,
                            "angle"     : grid_angle,
                            "indicators": allowedOutputIndicators
                    ]
                    def grid_output = grid_indicators.output
                    if (grid_output) {
                        if (grid_output.toLowerCase() in ["asc", "fgb"]) {
                            grid_indicators_tmp.output = grid_output.toLowerCase()
                        }
                    }
                    if (grid_indicators_tmp.output == "asc") {
                        if (rotated) {
                            throw new Exception("The ASCII grid format (asc) does not support rotated grids. Please use the fgb output or set the angle to 0")
                        }
                        if (!grid_rowCol && x_size != y_size) {
                            throw new Exception("The ASCII grid format (asc) supports only square cells. Please set the same x and y resolutions or use the fgb output")
                        }
                    }

                    String domainP = grid_indicators.domain as String
                    if (domainP!=null && domainP.toLowerCase() in ["zone", "zone_extended"]) {
                        grid_indicators_tmp.domain = domainP.toLowerCase() //Grid is computed to the zone
                    }

                    def lcz_lod = Geoindicators.DataUtils.asInteger(grid_indicators.lcz_lod)
                    if (lcz_lod!=null) {
                        if (lcz_lod < 0 || lcz_lod > 10) {
                            throw new Exception("The number of level of details to aggregate the LCZ must be between 0 and 10")
                        }
                        grid_indicators_tmp.put("lcz_lod", lcz_lod)
                    }
                    def sprawl_areas = Geoindicators.DataUtils.asBoolean(grid_indicators.urban_sprawl_areas)
                    if (sprawl_areas!=null) {
                        grid_indicators_tmp.put("urban_sprawl_areas", sprawl_areas)
                    }
                    defaultParameters.put("grid_indicators", grid_indicators_tmp)
                } else {
                    throw new Exception("Please set a valid list of indicator names in ${allowed_grid_indicators}")
                }
            }
        }

        //Check for road_traffic method
        def road_traffic = Geoindicators.DataUtils.asBoolean(processing_parameters.road_traffic)
        if (road_traffic!=null) {
            defaultParameters.put("road_traffic", road_traffic)
        }

        //Check if the noise indicators must be computed
        def noise_indicators = processing_parameters.noise_indicators
        if (noise_indicators) {
            def ground_acoustic = Geoindicators.DataUtils.asBoolean(noise_indicators.ground_acoustic)
            if (ground_acoustic!=null) {
                defaultParameters.put("noise_indicators", ["ground_acoustic": ground_acoustic])
            }
        }
        return defaultParameters
    } else {
        return defaultParameters
    }
}


/**
 * Save the geoclimate tables into files
 * @param id_zone the id of the zone
 * @param results a list of tables computed by geoclimate
 * @param ouputFolder the ouput folder
 * @param outputSRID srid code to reproject the result
 * @param reproject true if the file must reprojected
 * @param deleteOutputData delete the files if exist
 * @param outputZoneGeometry the extend of the zone to save
 * @param outputFileFormat format used to save the result in tables
 * @return
 */
def saveOutputFiles(def h2gis_datasource, def id_zone, def results, def outputFiles, def ouputFolder, def subFolderName, def outputSRID,
                    def reproject, def deleteOutputData, def outputGrid, Geometry outputZoneGeometry, String outputFileFormat = "fgb") throws Exception {
    def fileExtension = Geoindicators.WorkflowUtilities.getOutputFileFormat(outputFileFormat)
    //Create a subfolder to store each results
    def folderName = Geoindicators.WorkflowUtilities.formatLocation(id_zone)
    def subFolder = new File(ouputFolder.getAbsolutePath() + File.separator + subFolderName + folderName)
    if (!subFolder.exists()) {
        subFolder.mkdir()
    } else {
        FileUtilities.deleteFiles(subFolder)
    }

    def whereFilter = ""
    if (outputZoneGeometry) {
        whereFilter += """the_geom && ST_GEOMFROMTEXT('${outputZoneGeometry}',${outputZoneGeometry.getSRID()}) 
            and ST_INTERSECTS(the_geom, ST_GEOMFROMTEXT('${outputZoneGeometry}',${outputZoneGeometry.getSRID()}))"""
    }

    //We must save each files
    outputFiles.each { it ->
        if (it in ["grid_indicators", "grid_target"]) {
            if (outputGrid == "asc") {
                Geoindicators.WorkflowUtilities.saveToAscGrid(results."$it", subFolder.getAbsolutePath(), it, h2gis_datasource, outputSRID, reproject, deleteOutputData)
            } else {
                Geoindicators.WorkflowUtilities.saveInFile(results."$it", "${subFolder.getAbsolutePath() + File.separator + it}.${fileExtension}", h2gis_datasource, outputSRID, reproject, null, deleteOutputData)
            }
        } else if (it == "building_updated") {
            Geoindicators.WorkflowUtilities.saveToCSV(results."$it", "${subFolder.getAbsolutePath() + File.separator + it}.csv", h2gis_datasource, deleteOutputData)
        } else if (it in ["building", "road", "rail", "water", "vegetation", "impervious",
                          "urban_areas", "sea_land_mask", "road_traffic", "ground_acoustic",
                          "urban_sprawl_areas", "urban_cool_areas"]) {
            //Apply where filter
            Geoindicators.WorkflowUtilities.saveInFile(results."$it", "${subFolder.getAbsolutePath() + File.separator + it}.${fileExtension}", h2gis_datasource, outputSRID, reproject, whereFilter ? " WHERE " + whereFilter : null, deleteOutputData)
        } else if (it in ["building_indicators", "block_indicators", "rsu_utrf_area",
                          "rsu_utrf_floor_area", "building_utrf", "rsu_indicators",
                          "rsu_lcz"]) {
            Geoindicators.WorkflowUtilities.saveInFile(results."$it", "${subFolder.getAbsolutePath() + File.separator + it}.${fileExtension}", h2gis_datasource, outputSRID, reproject, whereFilter ? " WHERE " + whereFilter + " and ID_RSU IS NOT NULL" : " where ID_RSU IS NOT NULL", deleteOutputData)
        } else {
            Geoindicators.WorkflowUtilities.saveInFile(results."$it", "${subFolder.getAbsolutePath() + File.separator + it}.${fileExtension}", h2gis_datasource, outputSRID, reproject, null, deleteOutputData)
        }
    }
}

/**
 * Save the output tables in a database
 * @param output_datasource a connexion a database
 * @param h2gis_datasource local H2GIS database
 * @param outputTableNames name of the output tables
 * @param h2gis_tables name of H2GIS to save
 * @param id_zone id of the zone
 * @param outputSRID srid code to reproject the data *
 * @param reproject the output table
 * @param excluded_columns list of columns to exclude for each table saved in a database
 * @param outputZoneGeometry
 * @return
 */
def saveTablesInDatabase(JdbcDataSource output_datasource, JdbcDataSource h2gis_datasource, def outputTableNames,
                         def h2gis_tables, def id_zone, def inputSRID, def outputSRID, def reproject,
                         Map excluded_columns, Geometry outputZoneGeometry) throws Exception {

    def whereIntersects =""
    if(outputZoneGeometry) {
        whereIntersects<< """the_geom && ST_GEOMFROMTEXT('${outputZoneGeometry}',${outputZoneGeometry.getSRID()}) 
            and ST_INTERSECTS(the_geom, ST_GEOMFROMTEXT('${outputZoneGeometry}',${outputZoneGeometry.getSRID()}))"""
    }
    //Export building indicators
    indicatorTableBatchExportTable(output_datasource, outputTableNames.building_indicators, id_zone, h2gis_datasource, h2gis_tables.building_indicators
            , "WHERE ID_RSU IS NOT NULL " + whereIntersects, inputSRID, outputSRID, reproject, excluded_columns.get(outputTableNames.building_indicators))

    //Export block indicators
    indicatorTableBatchExportTable(output_datasource, outputTableNames.block_indicators, id_zone, h2gis_datasource, h2gis_tables.block_indicators
            , "WHERE ID_RSU IS NOT NULL "+whereIntersects, inputSRID, outputSRID, reproject,excluded_columns.get(outputTableNames.block_indicators))

    //Export rsu indicators
    indicatorTableBatchExportTable(output_datasource, outputTableNames.rsu_indicators, id_zone, h2gis_datasource, h2gis_tables.rsu_indicators
            , whereIntersects, inputSRID, outputSRID, reproject,excluded_columns.get(outputTableNames.rsu_indicators))

    //Export rsu lcz
    indicatorTableBatchExportTable(output_datasource, outputTableNames.rsu_lcz, id_zone, h2gis_datasource, h2gis_tables.rsu_lcz
            , whereIntersects, inputSRID, outputSRID, reproject,excluded_columns.get(outputTableNames.rsu_lcz))

    //Export rsu_utrf_area
    indicatorTableBatchExportTable(output_datasource, outputTableNames.rsu_utrf_area, id_zone, h2gis_datasource, h2gis_tables.rsu_utrf_area
            , whereIntersects, inputSRID, outputSRID, reproject,excluded_columns.get(outputTableNames.rsu_utrf_area))

    //Export rsu_utrf_floor_area
    indicatorTableBatchExportTable(output_datasource, outputTableNames.rsu_utrf_floor_area, id_zone, h2gis_datasource, h2gis_tables.rsu_utrf_floor_area
            , whereIntersects, inputSRID, outputSRID, reproject,excluded_columns.get(outputTableNames.rsu_utrf_floor_area))

    //Export grid_indicators
    indicatorTableBatchExportTable(output_datasource, outputTableNames.grid_indicators, id_zone, h2gis_datasource, h2gis_tables.grid_indicators
            , "", inputSRID, outputSRID, reproject,excluded_columns.get(outputTableNames.grid_indicators))

    //Export building_utrf
    indicatorTableBatchExportTable(output_datasource, outputTableNames.building_utrf, id_zone, h2gis_datasource, h2gis_tables.building_utrf
            , whereIntersects, inputSRID, outputSRID, reproject,excluded_columns.get(outputTableNames.building_utrf))

    //Export road_traffic
    indicatorTableBatchExportTable(output_datasource, outputTableNames.road_traffic, id_zone, h2gis_datasource, h2gis_tables.road_traffic
            , whereIntersects, inputSRID, outputSRID, reproject,excluded_columns.get(outputTableNames.road_traffic))

    //Export zone
    abstractModelTableBatchExportTable(output_datasource, outputTableNames.zone, id_zone, h2gis_datasource, h2gis_tables.zone
            , "", inputSRID, outputSRID, reproject,excluded_columns.get(outputTableNames.zone))

    //Export building
    abstractModelTableBatchExportTable(output_datasource, outputTableNames.building, id_zone, h2gis_datasource, h2gis_tables.building
            , whereIntersects, inputSRID, outputSRID, reproject,excluded_columns.get( outputTableNames.building))

    //Export road
    abstractModelTableBatchExportTable(output_datasource, outputTableNames.road, id_zone, h2gis_datasource, h2gis_tables.road
            , whereIntersects, inputSRID, outputSRID, reproject,excluded_columns.get(outputTableNames.road))
    //Export rail
    abstractModelTableBatchExportTable(output_datasource, outputTableNames.rail, id_zone, h2gis_datasource, h2gis_tables.rail
            , whereIntersects, inputSRID, outputSRID, reproject,excluded_columns.get(outputTableNames.rail))
    //Export vegetation
    abstractModelTableBatchExportTable(output_datasource, outputTableNames.vegetation, id_zone, h2gis_datasource, h2gis_tables.vegetation
            , whereIntersects, inputSRID, outputSRID, reproject, excluded_columns.get(outputTableNames.vegetation))
    //Export water
    abstractModelTableBatchExportTable(output_datasource, outputTableNames.water, id_zone, h2gis_datasource, h2gis_tables.water
            , whereIntersects, inputSRID, outputSRID, reproject,excluded_columns.get(outputTableNames.water))
    //Export impervious
    abstractModelTableBatchExportTable(output_datasource, outputTableNames.impervious, id_zone, h2gis_datasource, h2gis_tables.impervious
            , whereIntersects, inputSRID, outputSRID, reproject,excluded_columns.get(outputTableNames.impervious))

    //Export urban areas table
    abstractModelTableBatchExportTable(output_datasource, outputTableNames.urban_areas, id_zone, h2gis_datasource, h2gis_tables.urban_areas
            , whereIntersects, inputSRID, outputSRID, reproject,excluded_columns.get(outputTableNames.urban_areas))

    //Export sea land mask table
    abstractModelTableBatchExportTable(output_datasource, outputTableNames.sea_land_mask, id_zone, h2gis_datasource, h2gis_tables.sea_land_mask
            , whereIntersects, inputSRID, outputSRID, reproject,excluded_columns.get(outputTableNames.sea_land_mask))

    //Export building_updated table
    abstractModelTableBatchExportTable(output_datasource, outputTableNames.building_updated, id_zone, h2gis_datasource, h2gis_tables.building_updated
            , "", inputSRID, outputSRID, false,excluded_columns.get(outputTableNames.building_updated))

}


/**
 * Generic method to save the abstract model tables prepared in H2GIS to another database
 * @param output_datasource connexion to a database
 * @param output_table name of the output table
 * @param srid srid to reproject
 * @param h2gis_datasource local H2GIS database
 * @param h2gis_table_to_save name of the H2GIS table to save
 * @param batchSize size of the batch
 * @param filter to limit the data from H2GIS *
 * @param outputSRID srid code used to reproject the output table
 * @param reproject the output table
 * @param excluded_columns list of columns to exclude for each table saved in a database
 * @return
 */
def abstractModelTableBatchExportTable(JdbcDataSource output_datasource,
                                       def output_table, def id_zone, def h2gis_datasource, h2gis_table_to_save,
                                       def filter, def inputSRID, def outputSRID, def reproject, def excluded_columns) throws Exception {
    if (output_table) {
        if (h2gis_datasource.hasTable(h2gis_table_to_save)) {
            if (output_datasource.hasTable(output_table)) {
                output_datasource.execute("DELETE FROM $output_table WHERE id_zone= '${id_zone.replace("'","''")}'")
                //If the table exists we populate it with the last result
                info "Start to export the table $h2gis_table_to_save into the table $output_table for the zone $id_zone"
                int BATCH_MAX_SIZE = 100
                //We must exclude the columns to save in the database
                Map columnsToKeepWithType =h2gis_datasource.getColumnNamesTypes(h2gis_table_to_save)
                def columnNamesToSave =  columnsToKeepWithType.keySet()
                if(excluded_columns) {
                    columnsToKeepWithType.removeAll{ it->
                        excluded_columns.contains(it.key)
                    }
                }
                ITable inputRes = prepareTableOutput(h2gis_table_to_save, filter, inputSRID, h2gis_datasource, output_table, outputSRID, output_datasource,columnNamesToSave)
                if (inputRes) {
                    def outputColumns = output_datasource.getColumnNamesTypes(output_table)
                    def outputconnection = output_datasource.getConnection()
                    try {
                        //We check if the number of columns is not the same
                        //If there is more columns in the input table we alter the output table
                        def outPutColumnsNames = outputColumns.keySet()*.toUpperCase()
                        outPutColumnsNames.remove("GID")
                        def diffCols = columnNamesToSave.findAll { e -> !outPutColumnsNames.contains(e) }
                        def alterTable = ""
                        if (diffCols) {
                            columnsToKeepWithType.each { entry ->
                                if (diffCols.contains(entry.key)) {
                                    //DECFLOAT is not supported by POSTSGRESQL
                                    def dataType = entry.value.equalsIgnoreCase("decfloat") ? "FLOAT" : entry.value
                                    alterTable += "ALTER TABLE $output_table ADD COLUMN $entry.key $dataType;"
                                    outputColumns.put(entry.key, dataType)
                                }
                            }
                            output_datasource.execute(alterTable.toString())
                        }

                        def insertTable = "INSERT INTO $output_table (${outPutColumnsNames.join(",")}) VALUES("

                        def flatList = outPutColumnsNames.inject([]) { result, iter ->
                            result += ":${iter.toLowerCase()}"
                        }.join(",")
                        insertTable += flatList
                        insertTable += ")";
                        //Collect all values
                        def ouputValues = outPutColumnsNames.collectEntries { [it.toLowerCase(), null] }
                        ouputValues.put("id_zone", id_zone)
                        outputconnection.setAutoCommit(false);
                        output_datasource.withBatch(BATCH_MAX_SIZE, insertTable.toString()) { ps ->
                            inputRes.eachRow { row ->
                                //Fill the value
                                columnNamesToSave.each { columnName ->
                                    def inputValue = row.getObject(columnName)
                                    if (inputValue) {
                                        ouputValues.put(columnName.toLowerCase(), inputValue)
                                    } else {
                                        ouputValues.put(columnName.toLowerCase(), null)
                                    }
                                }
                                ps.addBatch(ouputValues)
                            }
                        }
                    } catch (SQLException e) {
                        error("Cannot save the table $output_table.\n", e);
                        return false;
                    } finally {
                        outputconnection.setAutoCommit(true);
                        info "The table $h2gis_table_to_save has been exported into the table $output_table"
                    }
                }
            } else {
                def tmpTable = null
                info "Start to export the table $h2gis_table_to_save into the table $output_table"
                List columnNamesToSave =h2gis_datasource.getColumnNames(h2gis_table_to_save)
                if(excluded_columns) {
                    columnNamesToSave = columnNamesToSave.findAll{it-> !excluded_columns.contains(it)}
                }
                if (filter) {
                    if (!reproject) {
                        tmpTable = Geoindicators.WorkflowUtilities.getTableToSave(h2gis_datasource, h2gis_table_to_save, null, columnNamesToSave, filter).save(output_datasource, output_table, true);
                    } else {
                        tmpTable = Geoindicators.WorkflowUtilities.getTableToSave(h2gis_datasource, h2gis_table_to_save, outputSRID, columnNamesToSave, filter).save(output_datasource, output_table, true);
                        //Because the select query reproject doesn't contain any geometry metadata
                        output_datasource.execute("""ALTER TABLE $output_table
                            ALTER COLUMN the_geom TYPE geometry(geometry, $outputSRID)
                            USING ST_SetSRID(the_geom,$outputSRID);""".toString());
                    }
                    if (tmpTable) {
                        //Workarround to update the SRID on resulset
                        output_datasource.execute """ALTER TABLE $output_table ALTER COLUMN the_geom TYPE geometry(GEOMETRY, $inputSRID) USING ST_SetSRID(the_geom,$inputSRID);""".toString()
                    }
                } else {
                    if (!reproject) {
                        tmpTable = Geoindicators.WorkflowUtilities.getTableToSave(h2gis_datasource, h2gis_table_to_save, null, columnNamesToSave, filter).save(output_datasource, output_table, true);
                    } else {
                        tmpTable = Geoindicators.WorkflowUtilities.getTableToSave(h2gis_datasource, h2gis_table_to_save, outputSRID, columnNamesToSave, filter).save(output_datasource, output_table, true);
                        //Because the select query reproject doesn't contain any geometry metadata
                        output_datasource.execute("""ALTER TABLE $output_table
                            ALTER COLUMN the_geom TYPE geometry(geometry, $outputSRID)
                            USING ST_SetSRID(the_geom,$outputSRID);""".toString());
                    }
                }
                if (tmpTable) {
                    output_datasource.execute("""ALTER TABLE $output_table ADD COLUMN IF NOT EXISTS gid serial;
                                              ALTER TABLE $output_table ADD COLUMN IF NOT EXISTS id_zone varchar;""")
                    output_datasource.execute("UPDATE $output_table SET id_zone= '${id_zone.replace("'","''")}'".toString())
                    output_datasource.execute("""CREATE INDEX IF NOT EXISTS idx_${output_table.replaceAll(".", "_")}_id_zone  ON $output_table (ID_ZONE)""".toString())
                    info "The table $h2gis_table_to_save has been exported into the table $output_table"
                } else {
                    warn "The table $h2gis_table_to_save hasn't been exported into the table $output_table"
                }
            }
        }
    }
}

/**
 * Generic method to save the indicator tables prepared in H2GIS to another database
 * @param output_datasource connexion to a database
 * @param output_table name of the output table
 * @param id_zone id of the zone
 * @param h2gis_datasource local H2GIS database
 * @param h2gis_table_to_save name of the H2GIS table to save
 * @param filter to limit the data from H2GIS *
 * @param inputSRID srid code of the inputable
 * @param outputSRID srid code used to reproject the output table
 * @param reproject true to reproject the table
 * @param excluded_columns list of columns to exclude for each table saved in a database
 * @return
 */
def indicatorTableBatchExportTable(JdbcDataSource output_datasource, def output_table, def id_zone,
                                   H2GIS h2gis_datasource, h2gis_table_to_save, def filter, def inputSRID, def outputSRID,
                                   def reproject,def excluded_columns) throws Exception {
    if (output_table) {
        if (h2gis_table_to_save) {
            if (h2gis_datasource.hasTable(h2gis_table_to_save)) {
                if (output_datasource.hasTable(output_table)) {
                    output_datasource.execute("DELETE FROM $output_table WHERE id_zone='${id_zone.replace("'","''")}'".toString())
                    //If the table exists we populate it with the last result
                    info "Start to export the table $h2gis_table_to_save into the table $output_table for the zone $id_zone"
                    int BATCH_MAX_SIZE = 100
                    //We must exclude the columns to save in the database
                    Map columnsToKeepWithType =h2gis_datasource.getColumnNamesTypes(h2gis_table_to_save)
                    if(excluded_columns) {
                        columnsToKeepWithType.removeAll{ it->
                            excluded_columns.contains(it.key)
                        }
                    }
                    def columnNamesToSave =  columnsToKeepWithType.keySet()
                    ITable inputRes = prepareTableOutput(h2gis_table_to_save, filter, inputSRID, h2gis_datasource, output_table, outputSRID, output_datasource, columnNamesToSave)
                    if (inputRes) {
                        def outputColumns = output_datasource.getColumnNamesTypes(output_table)
                        outputColumns.remove("gid")
                        def outputconnection = output_datasource.getConnection()
                        try {
                            //We check if the number of columns is not the same
                            //If there is more columns in the input table we alter the output table
                            def outPutColumnsNames = outputColumns.keySet()*.toUpperCase()
                            def diffCols = columnNamesToSave.findAll { e -> !outPutColumnsNames.contains(e) }
                            def alterTable = ""
                            if (diffCols) {
                                columnsToKeepWithType.each { entry ->
                                    if (diffCols.contains(entry.key)) {
                                        //DECFLOAT is not supported by POSTGRESQL
                                        def dataType = entry.value.equalsIgnoreCase("decfloat") ? "FLOAT" : entry.value
                                        alterTable += "ALTER TABLE $output_table ADD COLUMN $entry.key $dataType;"
                                        outputColumns.put(entry.key, dataType)
                                    }
                                }
                                output_datasource.execute(alterTable.toString())
                            }
                            def finalOutputColumns = outputColumns.keySet();

                            def insertTable = "INSERT INTO $output_table (${finalOutputColumns.join(",")}) VALUES("

                            def flatList = outputColumns.inject([]) { result, iter ->
                                result += ":${iter.key.toLowerCase()}"
                            }.join(",")
                            insertTable += flatList
                            insertTable += ")"
                            //Collect all values
                            def ouputValues = finalOutputColumns.collectEntries { [it.toLowerCase(), null] }
                            ouputValues.put("id_zone", id_zone)
                            outputconnection.setAutoCommit(false);
                            output_datasource.withBatch(BATCH_MAX_SIZE, insertTable.toString()) { ps ->
                                inputRes.eachRow { row ->
                                    //Fill the value
                                    columnNamesToSave.each { columnName ->
                                        def inputValue = row.getObject(columnName)
                                        if (inputValue) {
                                            ouputValues.put(columnName.toLowerCase(), inputValue)
                                        } else {
                                            ouputValues.put(columnName.toLowerCase(), null)
                                        }
                                    }
                                    ps.addBatch(ouputValues)
                                }
                            }

                        } catch (SQLException e) {
                            error("Cannot save the table $output_table.\n $e");
                            return false;
                        } finally {
                            outputconnection.setAutoCommit(true)
                            info "The table $h2gis_table_to_save has been exported into the table $output_table"
                        }
                    }
                } else {
                    def tmpTable = null
                    info "Start to export the table $h2gis_table_to_save into the table $output_table for the zone $id_zone"
                    List columnNamesToSave =h2gis_datasource.getColumnNames(h2gis_table_to_save)
                    if(excluded_columns) {
                        columnNamesToSave.removeAll(excluded_columns)
                    }
                    if (filter) {
                        if (!reproject) {
                            tmpTable = Geoindicators.WorkflowUtilities.getTableToSave(h2gis_datasource, h2gis_table_to_save, null, columnNamesToSave, filter).save(output_datasource, output_table, true)
                            if (tmpTable) {
                                //Workarround to update the SRID on resultset
                                output_datasource.execute( """ALTER TABLE $output_table ALTER COLUMN the_geom TYPE geometry(GEOMETRY, $inputSRID) USING ST_SetSRID(the_geom,$inputSRID);""")
                            }
                        } else {
                            tmpTable = Geoindicators.WorkflowUtilities.getTableToSave(h2gis_datasource, h2gis_table_to_save, outputSRID, columnNamesToSave, filter).save(output_datasource, output_table, true)
                            if (tmpTable) {
                                //Workarround to update the SRID on resultset
                                output_datasource.execute """ALTER TABLE $output_table ALTER COLUMN the_geom TYPE geometry(GEOMETRY, $outputSRID) USING ST_SetSRID(the_geom,$outputSRID);""".toString()
                            }
                        }

                    } else {
                        if (!reproject) {
                            tmpTable = Geoindicators.WorkflowUtilities.getTableToSave(h2gis_datasource, h2gis_table_to_save, null, columnNamesToSave, filter).save(output_datasource, output_table, true)
                        } else {
                            tmpTable = Geoindicators.WorkflowUtilities.getTableToSave(h2gis_datasource, h2gis_table_to_save, outputSRID, columnNamesToSave, filter).save(output_datasource, output_table, true)
                            if (tmpTable) {
                                //Because the select query reproject doesn't contain any geometry metadata
                                output_datasource.execute("""ALTER TABLE $output_table
                            ALTER COLUMN the_geom TYPE geometry(geometry, $outputSRID)
                            USING ST_SetSRID(the_geom,$outputSRID);""".toString())
                            }
                        }
                    }
                    if (tmpTable) {
                        output_datasource.execute("ALTER TABLE $output_table ADD COLUMN IF NOT EXISTS id_zone VARCHAR".toString())
                        output_datasource.execute("UPDATE $output_table SET id_zone=  '${id_zone.replace("'","''")}'")
                        output_datasource.execute("""CREATE INDEX IF NOT EXISTS idx_${output_table.replaceAll(".", "_")}_id_zone  ON $output_table (ID_ZONE)""".toString())
                        //Add GID column
                        output_datasource.execute """ALTER TABLE $output_table ADD COLUMN IF NOT EXISTS gid serial;""".toString()
                        info "The table $h2gis_table_to_save has been exported into the table $output_table"
                    } else {
                        warn "The table $h2gis_table_to_save hasn't been exported into the table $output_table"
                    }
                }
            }
        }
    }
}

/**
 * Method to prepare a ITable aka resultset to export table in a database
 * @param h2gis_table_to_save
 * @param inputSRID
 * @param h2gis_datasource
 * @param output_table
 * @param outputSRID
 * @param output_datasource
 * @return
 */
def prepareTableOutput(def h2gis_table_to_save, def filter, def inputSRID, H2GIS h2gis_datasource,
                       def output_table, def outputSRID, JdbcDataSource output_datasource, Collection columnsToKeep) throws Exception {
    boolean hasGeometryColumn = output_datasource.hasGeometryColumn(output_table)
    int targetTableSrid = output_datasource.getSrid(output_table)
    if (filter) {
        if(!hasGeometryColumn){
            return Geoindicators.WorkflowUtilities.getTableToSave(h2gis_datasource, h2gis_table_to_save, null, columnsToKeep,filter)
        }
        else if (outputSRID == 0) {
            if (inputSRID == targetTableSrid) {
                return Geoindicators.WorkflowUtilities.getTableToSave(h2gis_datasource, h2gis_table_to_save, null, columnsToKeep,filter)
            } else {
                if (targetTableSrid == 0 && inputSRID == 0) {
                    return Geoindicators.WorkflowUtilities.getTableToSave(h2gis_datasource, h2gis_table_to_save, null, columnsToKeep,filter)
                } else if (targetTableSrid != 0 && inputSRID != 0) {
                    return Geoindicators.WorkflowUtilities.getTableToSave(h2gis_datasource, h2gis_table_to_save, targetTableSrid, columnsToKeep,filter)
                } else {
                    error("Cannot export the $h2gis_table_to_save into the table $output_table \n due to inconsistent SRID")
                    return
                }
            }
        } else {
            if (inputSRID == targetTableSrid) {
                return Geoindicators.WorkflowUtilities.getTableToSave(h2gis_datasource, h2gis_table_to_save, null, columnsToKeep,filter)
            } else {
                if (targetTableSrid == 0 && inputSRID == 0) {
                    return Geoindicators.WorkflowUtilities.getTableToSave(h2gis_datasource, h2gis_table_to_save, null, columnsToKeep,filter)
                } else if (targetTableSrid != 0 && inputSRID != 0) {
                    return Geoindicators.WorkflowUtilities.getTableToSave(h2gis_datasource, h2gis_table_to_save, targetTableSrid, columnsToKeep,filter)
                } else {
                    error("Cannot export the $h2gis_table_to_save into the table $output_table \n due to inconsistent SRID")
                    return
                }
            }
        }
    } else {
        if(!hasGeometryColumn){
            return Geoindicators.WorkflowUtilities.getTableToSave(h2gis_datasource, h2gis_table_to_save, null, columnsToKeep,filter)
        }
        else if (outputSRID == 0) {
            if (inputSRID == targetTableSrid) {
                return Geoindicators.WorkflowUtilities.getTableToSave(h2gis_datasource, h2gis_table_to_save, null, columnsToKeep,filter)
            } else {
                if (targetTableSrid == 0 && inputSRID == 0) {
                    return Geoindicators.WorkflowUtilities.getTableToSave(h2gis_datasource, h2gis_table_to_save, null, columnsToKeep,filter)
                } else if (targetTableSrid != 0 && inputSRID != 0) {
                    return Geoindicators.WorkflowUtilities.getTableToSave(h2gis_datasource, h2gis_table_to_save, targetTableSrid, columnsToKeep,filter)
                } else {
                    error("Cannot export the $h2gis_table_to_save into the table $output_table \n due to inconsistent SRID")
                    return
                }
            }
        } else {
            if (inputSRID == targetTableSrid) {
                return Geoindicators.WorkflowUtilities.getTableToSave(h2gis_datasource, h2gis_table_to_save, null, columnsToKeep,filter)
            } else {
                if (targetTableSrid == 0 && inputSRID == 0) {
                    return Geoindicators.WorkflowUtilities.getTableToSave(h2gis_datasource, h2gis_table_to_save, null, columnsToKeep,filter)
                } else if (targetTableSrid != 0 && inputSRID != 0) {
                    return Geoindicators.WorkflowUtilities.getTableToSave(h2gis_datasource, h2gis_table_to_save, targetTableSrid, columnsToKeep,filter)
                } else {
                    error("Cannot export the $h2gis_table_to_save into the table $output_table \n due to inconsistent SRID")
                    return
                }
            }
        }
    }
}

/**
 * This process chains a set of subprocesses to extract and transform the OSM data into
 * the geoclimate model
 *
 * @param datasource a connection to the database where the result files should be stored
 * @param osmTablesPrefix The prefix used for naming the 11 OSM tables build from the OSM file
 * @param zoneToExtract A zone to extract. Can be, a name of the place (neighborhood, city, etc. - cf https://wiki.openstreetmap.org/wiki/Key:level)
 * or a bounding box specified as a JTS envelope
 * @param distance The integer value to expand the envelope of zone
 * @return
 */
Map buildGeoclimateLayers(JdbcDataSource datasource, Object zoneToExtract,
                          float distance = 500, int hLevMin = 3) throws Exception {
    if (datasource == null) {
        throw new Exception("Cannot access to the database to store the osm data")
    }

    debug "Building OSM GIS layers"
    Map res = OSM.InputDataLoading.extractAndCreateGISLayers(datasource, zoneToExtract, distance)
    if (res) {
        debug "OSM GIS layers created"
        def buildingTableName = res.building
        def roadTableName = res.road
        def railTableName = res.rail
        def vegetationTableName = res.vegetation
        def hydroTableName = res.water
        def imperviousTableName = res.impervious
        def zone = res.zone
        def zoneEnvelopeTableName = res.zone_envelope
        def epsg = datasource.getSpatialTable(zone).srid
        if (zoneEnvelopeTableName != null) {
            debug "Formating OSM GIS layers"
            Map buildingLayers = OSM.InputDataFormatting.formatBuildingLayer(datasource, buildingTableName, zoneEnvelopeTableName)
            buildingTableName = buildingLayers.building

            roadTableName = OSM.InputDataFormatting.formatRoadLayer(datasource, roadTableName, zoneEnvelopeTableName)

            railTableName = OSM.InputDataFormatting.formatRailsLayer(datasource, railTableName, zoneEnvelopeTableName)

            vegetationTableName = OSM.InputDataFormatting.formatVegetationLayer(datasource, vegetationTableName, zoneEnvelopeTableName)

            hydroTableName = OSM.InputDataFormatting.formatWaterLayer(datasource, hydroTableName, zoneEnvelopeTableName)

            imperviousTableName = OSM.InputDataFormatting.formatImperviousLayer(datasource, imperviousTableName, zoneEnvelopeTableName)

            debug "OSM GIS layers formated"
        }

        return [building  : buildingTableName, road: roadTableName,
                rail      : railTableName, water: hydroTableName,
                vegetation: vegetationTableName, impervious: imperviousTableName,
                zone      : zone, zone_envelope: zoneEnvelopeTableName]
    }
}


/**
 * Check the locations parameter of the configuration file and return them as a set
 *
 * @param locations the value of the locations parameter. A location can be :
 * - a place name supported by Nominatim (e.g. "Paimpol")
 * - a list of 4 coordinates in degrees to define a bbox [lat_min, lon_min, lat_max, lon_max]
 * - a list of 3 values to define a point in degrees plus a distance in meters [lat, lon, distance]
 * @return the set of locations
 * @throws Exception if the parameter or one of the locations is invalid
 */
Set checkLocations(def locations) throws Exception {
    def help = """The locations parameter must be a list where each location is either :
 - a place name supported by Nominatim (e.g. "Paimpol")
 - a list of 4 coordinates in degrees to define a bbox [lat_min, lon_min, lat_max, lon_max]
 - a list of 3 values to define a point in degrees plus a distance in meters [lat, lon, distance]
e.g. "locations" : ["Paimpol", [48.49749, 5.25349, 48.58082, 5.33682], [43.726898, 7.298452, 100]]"""
    if (!locations) {
        throw new Exception("Please set at least one OSM location.\n$help")
    }
    if (!(locations in Collection)) {
        throw new Exception("Invalid locations parameter : ${locations}. It must be a list.\n$help")
    }
    // A single bbox or point written without the enclosing list, e.g. [48.4, 5.2, 48.5, 5.3]
    if (locations.size() in [3, 4] && locations.every { it instanceof Number }) {
        throw new Exception("Invalid locations parameter : ${locations}. It looks like a single bbox or point, " +
                "it must be enclosed in a list : [${locations}].\n$help")
    }
    def errors = locations.collect { location ->
        if (location instanceof String) {
            return location.trim() ? null : "a place name cannot be an empty text"
        } else if (location in Collection) {
            def error = Geoindicators.WorkflowUtilities.checkCoordinatesLocation(location)
            if (!error) {
                // OSM coordinates are latitudes and longitudes in degrees
                def latitudes = location.size() == 4 ? [location[0], location[2]] : [location[0]]
                def longitudes = location.size() == 4 ? [location[1], location[3]] : [location[1]]
                if (!latitudes.every { it >= -90 && it <= 90 } || !longitudes.every { it >= -180 && it <= 180 }) {
                    error = "${location} : the coordinates must be in degrees with latitudes between -90 and 90 " +
                            "and longitudes between -180 and 180"
                }
            }
            return error
        }
        return "${location} : a location must be a place name written as text or a list of coordinates"
    }.findAll()
    if (errors) {
        throw new Exception("Invalid locations parameter :\n - ${errors.join('\n - ')}\n$help")
    }
    return locations as Set
}
