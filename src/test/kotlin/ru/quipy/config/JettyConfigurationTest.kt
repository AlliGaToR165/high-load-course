package ru.quipy.config

import jakarta.servlet.http.HttpServlet
import jakarta.servlet.http.HttpServletRequest
import jakarta.servlet.http.HttpServletResponse
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test
import org.springframework.boot.web.embedded.jetty.JettyServletWebServerFactory
import org.springframework.boot.web.server.Http2
import org.springframework.boot.web.servlet.ServletContextInitializer
import org.springframework.core.io.ClassPathResource
import org.springframework.core.io.support.PropertiesLoaderUtils
import java.net.InetAddress
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class JettyConfigurationTest {
    @Test
    fun `first POST upgrades to h2c and concurrent requests share the connection`() {
        val settings = PropertiesLoaderUtils.loadProperties(ClassPathResource("application.properties"))
        val factory = JettyServletWebServerFactory(0).apply {
            address = InetAddress.getByName("127.0.0.1")
            http2 = Http2().apply { isEnabled = settings.getProperty("server.http2.enabled").toBoolean() }
            addServerCustomizers(JettyConfiguration().configureConnectors())
        }
        val concurrent = CountDownLatch(2)
        val server = factory.getWebServer(ServletContextInitializer { context ->
            context.addServlet("probe", object : HttpServlet() {
                override fun doPost(req: HttpServletRequest, resp: HttpServletResponse) {
                    if (req.requestURI == "/parallel") {
                        concurrent.countDown()
                        check(concurrent.await(3, TimeUnit.SECONDS))
                    }
                    resp.writer.print(req.remotePort)
                }
            }).addMapping("/*")
        })
        try {
            server.start()
            val client = HttpClient.newHttpClient()
            fun post(path: String) = HttpRequest.newBuilder(URI("http://127.0.0.1:${server.port}/$path"))
                .timeout(Duration.ofSeconds(5))
                .POST(HttpRequest.BodyPublishers.noBody()).build()
            val body = HttpResponse.BodyHandlers.ofString()
            val first = client.send(post("upgrade"), body)
            assertEquals(200, first.statusCode())
            assertEquals(HttpClient.Version.HTTP_2, first.version())
            val requests = List(2) { client.sendAsync(post("parallel"), body) }
            for (future in requests) {
                val response = future.join()
                assertEquals(200, response.statusCode())
                assertEquals(HttpClient.Version.HTTP_2, response.version())
                assertEquals(first.body(), response.body())
            }
        } finally {
            server.stop()
        }
    }
}
