package ru.quipy.payments.logic

import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule
import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.async
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.mockito.Mockito
import ru.quipy.core.BasicAggregateRegistry
import ru.quipy.core.EventSourcingProperties
import ru.quipy.database.EventStore
import ru.quipy.domain.EventRecord
import ru.quipy.mapper.JsonEventMapper
import ru.quipy.payments.api.PaymentAggregate
import ru.quipy.payments.api.PaymentCreatedEvent
import ru.quipy.payments.api.PaymentSubmittedEvent
import ru.quipy.payments.api.newPaymentId
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class PaymentJournalTest {
    @Test
    fun `payment IDs sort by millisecond and retain random bits within a millisecond`() {
        val now = System.currentTimeMillis()
        val ids = List(1_000) { newPaymentId(now) }
        val next = newPaymentId(now + 1)
        assertEquals(1_000, ids.toSet().size)
        assertTrue(ids.all { it.version() == 7 && it.variant() == 2 && it.toString() < next.toString() })
    }

    @Test
    fun `concurrent appends wait for commit and keep independent histories`() = runBlocking {
        val registry = BasicAggregateRegistry().apply {
            register<UUID, PaymentAggregate, PaymentAggregateState>(PaymentAggregate::class, PaymentAggregateState::class) {
                registerStateTransition(PaymentCreatedEvent::class, PaymentAggregateState::paymentCreatedApply)
                registerStateTransition(PaymentSubmittedEvent::class, PaymentAggregateState::paymentSubmittedApply)
            }
        }
        val mapper = JsonEventMapper(jacksonObjectMapper().registerModule(JavaTimeModule()))
        val properties = Mockito.mock(EventSourcingProperties::class.java).apply {
            Mockito.`when`(snapshotFrequency).thenReturn(100)
            Mockito.`when`(spinLockMaxAttempts).thenReturn(3)
        }
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        val batches = mutableListOf<List<EventRecord>>()
        val store = Mockito.mock(EventStore::class.java) { call ->
            if (call.method.name == "insertEventRecords") {
                batches.add(call.getArgument(1))
                entered.countDown()
                check(release.await(5, TimeUnit.SECONDS))
                null
            } else Mockito.RETURNS_DEFAULTS.answer(call)
        }
        PaymentJournal(store, registry, mapper, properties).use { journal ->
            fun create() = async(start = CoroutineStart.UNDISPATCHED) {
                journal.create(UUID.randomUUID(), UUID.randomUUID(), 100)
            }
            val first = create()
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS))
                val second = create()
                val third = create()
                assertFalse(first.isCompleted)
                assertFalse(second.isCompleted)
                assertFalse(third.isCompleted)
                release.countDown()
                first.await()
                val a = second.await()
                val b = third.await()
                assertEquals(listOf(a.id, b.id), batches[1].map { it.aggregateId })
                for (payment in listOf(a, b)) {
                    payment.update { it.logSubmission(true, UUID.randomUUID(), now(), Duration.ZERO) }
                    val records = batches.flatten().filter { it.aggregateId == payment.id }
                    assertEquals(listOf(1L, 2L), records.map { it.aggregateVersion })
                    val submitted = mapper.toEvent(records.last().payload, PaymentSubmittedEvent::class) as PaymentSubmittedEvent
                    val created = mapper.toEvent(records.first().payload, PaymentCreatedEvent::class) as PaymentCreatedEvent
                    assertEquals(created.orderId, submitted.orderId)
                }
            } finally {
                release.countDown()
            }
        }
    }
}
