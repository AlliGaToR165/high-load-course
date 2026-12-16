package ru.quipy.payments.config

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.fasterxml.jackson.module.kotlin.registerKotlinModule
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.asExecutor
import org.springframework.beans.factory.annotation.Value
import org.springframework.boot.context.properties.EnableConfigurationProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import ru.quipy.apigateway.ratelimit.PaymentCallAdmission
import ru.quipy.payments.logic.*
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.util.*
import java.time.Duration


@Configuration
@EnableConfigurationProperties(AdaptiveTimeoutSettings::class)
class PaymentAccountsConfig {
    companion object {
        // Reuse the h2c connection negotiated during account discovery.
        private val javaClient = HttpClient.newBuilder()
            .executor(Dispatchers.Default.asExecutor())
            .connectTimeout(Duration.ofSeconds(5))
            .build()
        private val mapper = ObjectMapper().registerKotlinModule().registerModules(JavaTimeModule())
    }

    @Value("\${payment.hostPort}")
    lateinit var paymentProviderHostPort: String

    @Value("\${payment.service-name}")
    lateinit var serviceName: String

    @Value("\${payment.token}")
    lateinit var token: String

    @Value("#{'\${payment.accounts}'.split(',')}")
    lateinit var allowedAccounts: List<String>

    @Bean
    fun paymentAccountProperties(): List<PaymentAccountProperties> {
        val request = HttpRequest.newBuilder()
            .uri(URI("http://${paymentProviderHostPort}/external/accounts?serviceName=$serviceName&token=$token"))
            .GET()
            .build()

        val resp = javaClient.send(request, HttpResponse.BodyHandlers.ofString())

        println("\nPayment accounts list:")
        return mapper.readValue<List<PaymentAccountProperties>>(
            resp.body(),
            mapper.typeFactory.constructCollectionType(List::class.java, PaymentAccountProperties::class.java)
        )
            .filter { it.accountName in allowedAccounts }
            .map { it.copy(enabled = true) }
            .onEach(::println)
    }

    @Bean
    fun accountAdapters(
        paymentAccountProperties: List<PaymentAccountProperties>,
        paymentCallAdmission: PaymentCallAdmission,
        @Value("\${payment.retry.max-attempts}") maxAttempts: Int,
        @Value("\${payment.retry.http-statuses}") retryableStatuses: Set<Int>,
        @Value("\${payment.retry.processing-time-factor}") processingTimeFactor: Double,
        @Value("\${payment.retry.attempt-timeout}") attemptTimeout: Duration,
        @Value("\${payment.retry.response-timeout-reserve}") responseTimeoutReserve: Duration,
        adaptiveSettings: AdaptiveTimeoutSettings,
    ): List<PaymentExternalSystemAdapter> {
        return paymentAccountProperties.map {
            PaymentExternalSystemAdapterImpl(
                it,
                paymentProviderHostPort,
                token,
                paymentCallAdmission,
                maxAttempts,
                retryableStatuses,
                processingTimeFactor,
                attemptTimeout,
                responseTimeoutReserve,
                adaptiveSettings,
                javaClient,
            )
        }
    }

}
