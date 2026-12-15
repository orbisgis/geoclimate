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
package org.orbisgis.geoclimate.osmtools

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.orbisgis.geoclimate.osmtools.utils.Utilities

import java.nio.charset.StandardCharsets
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger
import java.util.zip.GZIPInputStream

import static org.junit.jupiter.api.Assertions.*

/**
 * Test the download of the Overpass data against a local fake Overpass server,
 * so no query is sent to the real Overpass servers.
 */
class OverpassDownloadTest {

    static final String OSM_DATA = """<?xml version="1.0" encoding="UTF-8"?>
<osm version="0.6" generator="Overpass API">
  <node id="1" lat="43.7" lon="7.29"/>
</osm>"""

    @TempDir
    File folder

    HttpServer server
    AtomicInteger calls = new AtomicInteger()
    /** Number of queries sent to the endpoint which is down */
    AtomicInteger downCalls = new AtomicInteger()
    /** Answers returned by the fake server, one per call, the last one is repeated */
    List<Closure> answers = []

    long previousDelay
    int previousStatusTimeout
    long previousRoundDelay

    @BeforeEach
    void startServer() {
        server = HttpServer.create(new InetSocketAddress("localhost", 0), 0)
        //A slow answer must not block the other requests
        server.setExecutor(Executors.newCachedThreadPool())
        server.createContext("/api/interpreter", { HttpExchange exchange ->
            int call = calls.getAndIncrement()
            def answer = answers[Math.min(call, answers.size() - 1)]
            answer(exchange)
            exchange.close()
        })
        server.createContext("/api/status", { HttpExchange exchange ->
            send(exchange, 200, "Rate limit: 2\n1 slots available now.\n")
            exchange.close()
        })
        //An endpoint which is down : its status answers 503
        server.createContext("/down/status", { HttpExchange exchange ->
            send(exchange, 503, "Service unavailable")
            exchange.close()
        })
        server.createContext("/down/interpreter", { HttpExchange exchange ->
            downCalls.incrementAndGet()
            send(exchange, 503, "Service unavailable")
            exchange.close()
        })
        //An endpoint with a status in error, its interpreter uses the answers list
        server.createContext("/badround/status", { HttpExchange exchange ->
            send(exchange, 502, "Bad gateway")
            exchange.close()
        })
        server.createContext("/badround/interpreter", { HttpExchange exchange ->
            int call = calls.getAndIncrement()
            def answer = answers[Math.min(call, answers.size() - 1)]
            answer(exchange)
            exchange.close()
        })
        //An endpoint with a broken status page and a working interpreter
        server.createContext("/badstatus/status", { HttpExchange exchange ->
            send(exchange, 502, "Bad gateway")
            exchange.close()
        })
        server.createContext("/badstatus/interpreter", { HttpExchange exchange ->
            send(exchange, 200, OSM_DATA)
            exchange.close()
        })
        //An endpoint with a status page too slow to answer and a working interpreter
        server.createContext("/slowstatus/status", { HttpExchange exchange ->
            Thread.sleep(1000)
            send(exchange, 200, "Rate limit: 2\n1 slots available now.\n")
            exchange.close()
        })
        server.createContext("/slowstatus/interpreter", { HttpExchange exchange ->
            send(exchange, 200, OSM_DATA)
            exchange.close()
        })
        //An endpoint without status page (404 on /nostatus/status)
        server.createContext("/nostatus/interpreter", { HttpExchange exchange ->
            send(exchange, 200, OSM_DATA)
            exchange.close()
        })
        server.start()
        System.setProperty("OVERPASS_ENDPOINT", "http://localhost:${server.address.port}/api")
        previousDelay = Utilities.OVERPASS_RETRY_DELAY
        Utilities.OVERPASS_RETRY_DELAY = 10
        previousStatusTimeout = Utilities.OVERPASS_STATUS_TIMEOUT
        previousRoundDelay = Utilities.OVERPASS_ROUND_DELAY
        Utilities.OVERPASS_ROUND_DELAY = 10
    }

    @AfterEach
    void stopServer() {
        server.stop(0)
        System.clearProperty("OVERPASS_ENDPOINT")
        System.clearProperty("OVERPASS_MAX_ATTEMPTS")
        System.clearProperty("OVERPASS_FALLBACK_ENDPOINTS")
        Utilities.OVERPASS_RETRY_DELAY = previousDelay
        Utilities.OVERPASS_STATUS_TIMEOUT = previousStatusTimeout
        Utilities.OVERPASS_ROUND_DELAY = previousRoundDelay
        System.clearProperty("OVERPASS_MAX_RETRY_ROUNDS")
    }

    static void send(HttpExchange exchange, int code, String body) {
        byte[] bytes = body.getBytes(StandardCharsets.UTF_8)
        exchange.sendResponseHeaders(code, bytes.length)
        exchange.responseBody.withStream { it.write(bytes) }
    }

    static String readGzip(File file) {
        return new GZIPInputStream(new FileInputStream(file)).getText("UTF-8")
    }

    @Test
    void retryAfterTooManyRequests() {
        answers = [{ send(it, 429, "Too many requests") },
                   { send(it, 504, "Gateway timeout") },
                   { send(it, 200, OSM_DATA) }]
        def file = new File(folder, "data.osm.gz")
        assertTrue OSMTools.Utilities.executeOverPassQuery("node(1);out;", file)
        assertEquals 3, calls.get()
        //The server did not gzip the answer, the file must be gzipped anyway
        assertEquals OSM_DATA, readGzip(file)
        //No temporary file left
        assertEquals 1, folder.listFiles().length
    }

    @Test
    void serverStatus() {
        def status = OSMTools.Utilities.getServerStatus()
        assertNotNull status
        assertTrue status.contains("slots available now")
    }

    @Test
    void noRetryOnBadRequest() {
        answers = [{ send(it, 400, "<p><strong style=\"color:#FF0000\">Error</strong>: line 1: parse error</p>") }]
        def file = new File(folder, "data.osm.gz")
        assertFalse OSMTools.Utilities.executeOverPassQuery("bad query", file)
        assertEquals 1, calls.get()
        assertFalse file.exists()
    }

    @Test
    void incompleteAnswerIsNotKept() {
        System.setProperty("OVERPASS_MAX_ATTEMPTS", "2")
        System.setProperty("OVERPASS_MAX_RETRY_ROUNDS", "0")
        answers = [{
                       send(it, 200, OSM_DATA.replace("</osm>",
                               "<remark> runtime error: Query timed out in \"query\" at line 1 after 25 seconds. </remark>\n</osm>"))
                   }]
        def file = new File(folder, "data.osm.gz")
        assertFalse OSMTools.Utilities.executeOverPassQuery("node(1);out;", file)
        assertEquals 2, calls.get()
        //Nothing must be cached
        assertEquals 0, folder.listFiles().length
    }

    @Test
    void fallbackEndpoint() {
        System.setProperty("OVERPASS_MAX_ATTEMPTS", "1")
        answers = [{ send(it, 200, OSM_DATA) }]
        def port = server.address.port
        //The main endpoint does not answer, the fallback one is used
        System.setProperty("OVERPASS_ENDPOINT", "http://localhost:1/api")
        System.setProperty("OVERPASS_FALLBACK_ENDPOINTS", "http://localhost:${port}/api/")
        try {
            def file = new File(folder, "data.osm")
            assertTrue OSMTools.Utilities.executeOverPassQuery("node(1);out;", file)
            assertEquals OSM_DATA, file.getText("UTF-8")
        } finally {
            System.clearProperty("OVERPASS_FALLBACK_ENDPOINTS")
        }
    }

    @Test
    void defaultRetryPolicy() {
        //3 attempts every 20 s on an endpoint, then 3 new rounds after 30 s, 60 s and 120 s
        assertEquals 3, Utilities.OVERPASS_MAX_ATTEMPTS
        assertEquals 20000L, previousDelay
        assertEquals 3, Utilities.OVERPASS_MAX_RETRY_ROUNDS
        assertEquals 30000L, previousRoundDelay
        answers = [{ send(it, 504, "Gateway timeout") }]
        def file = new File(folder, "data.osm")
        assertFalse OSMTools.Utilities.executeOverPassQuery("node(1);out;", file)
        //3 attempts in each of the 4 rounds
        assertEquals 12, calls.get()
        assertFalse file.exists()
    }

    @Test
    void newRoundAfterAllEndpointsFailed() {
        //The only endpoint has a status in error : one attempt per round, the server is free at the third round
        System.setProperty("OVERPASS_ENDPOINT", "http://localhost:${server.address.port}/badround")
        answers = [{ send(it, 502, "At capacity") }, { send(it, 502, "At capacity") }, { send(it, 200, OSM_DATA) }]
        def file = new File(folder, "data.osm")
        assertTrue OSMTools.Utilities.executeOverPassQuery("node(1);out;", file)
        assertEquals 3, calls.get()
        assertEquals OSM_DATA, file.getText("UTF-8")
    }

    @Test
    void noNewRound() {
        System.setProperty("OVERPASS_MAX_RETRY_ROUNDS", "0")
        System.setProperty("OVERPASS_ENDPOINT", "http://localhost:${server.address.port}/down")
        def file = new File(folder, "data.osm")
        assertFalse OSMTools.Utilities.executeOverPassQuery("node(1);out;", file)
        assertEquals 1, downCalls.get()
    }

    @Test
    void endpointWithStatusErrorIsTriedOnce() {
        answers = [{ send(it, 200, OSM_DATA) }]
        def port = server.address.port
        System.setProperty("OVERPASS_ENDPOINT", "http://localhost:${port}/down")
        System.setProperty("OVERPASS_FALLBACK_ENDPOINTS", "http://localhost:${port}/api")
        def file = new File(folder, "data.osm")
        assertTrue OSMTools.Utilities.executeOverPassQuery("node(1);out;", file)
        //Only one query is sent to the endpoint which is down, then the next endpoint is used
        assertEquals 1, downCalls.get()
        assertEquals 1, calls.get()
        assertEquals OSM_DATA, file.getText("UTF-8")
    }

    @Test
    void allEndpointsDown() {
        def port = server.address.port
        System.setProperty("OVERPASS_ENDPOINT", "http://localhost:${port}/down")
        System.setProperty("OVERPASS_FALLBACK_ENDPOINTS", "http://localhost:1/api")
        def file = new File(folder, "data.osm")
        assertFalse OSMTools.Utilities.executeOverPassQuery("node(1);out;", file)
        //One query per round (4 rounds) on the endpoint with a status in error, none on the unreachable one
        assertEquals 4, downCalls.get()
        assertEquals 0, calls.get()
        assertFalse file.exists()
    }

    @Test
    void statusInErrorButInterpreterWorks() {
        System.setProperty("OVERPASS_ENDPOINT", "http://localhost:${server.address.port}/badstatus")
        def file = new File(folder, "data.osm")
        assertTrue OSMTools.Utilities.executeOverPassQuery("node(1);out;", file)
        assertEquals OSM_DATA, file.getText("UTF-8")
    }

    @Test
    void slowStatusIsNotSkipped() {
        //The server is reachable but its status page is too slow : the query is sent anyway
        Utilities.OVERPASS_STATUS_TIMEOUT = 200
        System.setProperty("OVERPASS_ENDPOINT", "http://localhost:${server.address.port}/slowstatus")
        def file = new File(folder, "data.osm")
        assertTrue OSMTools.Utilities.executeOverPassQuery("node(1);out;", file)
        assertEquals OSM_DATA, file.getText("UTF-8")
    }

    @Test
    void endpointWithoutStatusPage() {
        System.setProperty("OVERPASS_ENDPOINT", "http://localhost:${server.address.port}/nostatus")
        def file = new File(folder, "data.osm")
        assertTrue OSMTools.Utilities.executeOverPassQuery("node(1);out;", file)
        assertEquals OSM_DATA, file.getText("UTF-8")
    }

    @Test
    void setOverpassEndpoints() {
        OSMTools.Utilities.setOverpassEndpoints(["https://a.org/api", "", null, "https://b.org/api/", " https://c.org/api "])
        assertEquals(["https://a.org/api", "https://b.org/api", "https://c.org/api"], OSMTools.Utilities.getOverpassEndpoints())
        //A single endpoint keeps the fallback endpoints
        OSMTools.Utilities.setOverpassEndpoints("https://d.org/api")
        assertEquals(["https://d.org/api", "https://b.org/api", "https://c.org/api"], OSMTools.Utilities.getOverpassEndpoints())
        //A list replaces all the endpoints
        OSMTools.Utilities.setOverpassEndpoints(["https://e.org/api"])
        assertEquals(["https://e.org/api"], OSMTools.Utilities.getOverpassEndpoints())
        OSMTools.Utilities.setOverpassEndpoints(null)
        assertEquals([Utilities.OVERPASS_ENDPOINT], OSMTools.Utilities.getOverpassEndpoints())
        OSMTools.Utilities.setOverpassEndpoints([])
        assertEquals([Utilities.OVERPASS_ENDPOINT], OSMTools.Utilities.getOverpassEndpoints())
    }
}