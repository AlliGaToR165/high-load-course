package ru.quipy.payments.logic

import jakarta.annotation.PreDestroy
import org.springframework.stereotype.Service
import ru.quipy.common.utils.NamedThreadFactory
import ru.quipy.core.AggregateRegistry
import ru.quipy.database.EventStore
import ru.quipy.domain.Event
import ru.quipy.domain.EventRecord
import ru.quipy.mapper.EventMapper
import ru.quipy.payments.api.PaymentAggregate
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/** Each payment has one sequential chain of commands, from creation through the last retry. */
@Service
class PaymentJournal(
    private val store: EventStore,
    registry: AggregateRegistry,
    private val mapper: EventMapper,
) : AutoCloseable {
    private val aggregate = requireNotNull(
        registry.getStateTransitionInfo<UUID, PaymentAggregate, PaymentAggregateState>(PaymentAggregate::class)
    ) { "Payment aggregate is not registered" }
    private val writer = Executors.newSingleThreadExecutor(NamedThreadFactory("payment-writer"))
    private var pending: Batch? = null

    private class Batch {
        val records = mutableListOf<EventRecord>()
        val committed = CompletableFuture<Unit>()
    }

    // Each admitted payment waits for its commit before submitting another event.
    // The writer detaches a batch under the lock, then performs JDBC outside it.
    @Synchronized
    private fun append(record: EventRecord): CompletableFuture<Unit> {
        check(!writer.isShutdown) { "Payment journal is closed" }
        val batch = pending?.takeIf { it.records.size < 256 } ?: Batch().also { next ->
            writer.execute { flush(next) }
            pending = next
        }
        batch.records.add(record)
        return batch.committed
    }

    private fun flush(batch: Batch) {
        synchronized(this) {
            if (pending === batch) pending = null
        }
        try {
            store.insertEventRecords(aggregate.aggregateEventsTableName, batch.records)
            batch.committed.complete(Unit)
        } catch (e: Exception) {
            batch.committed.completeExceptionally(e)
        }
    }

    fun create(id: UUID, orderId: UUID, amount: Int): CompletableFuture<Payment> {
        val payment = Payment(id, amount)
        return payment.update { it.create(id, orderId, amount) }.thenApply { payment }
    }

    inner class Payment internal constructor(val id: UUID, val amount: Int) {
        private val state = aggregate.emptyStateCreator()
        private var version = 0L

        fun update(command: (PaymentAggregateState) -> Event<PaymentAggregate>): CompletableFuture<Unit> {
            val event = command(state)
            val transition = aggregate.getStateTransitionFunction(event.name)
            event.version = version + 1
            // Match the record key and version used by Tiny ES for replay.
            val record = EventRecord(
                id = "$id-${event.version}",
                aggregateId = id,
                aggregateVersion = event.version,
                eventTitle = event.name,
                payload = mapper.eventToString(event),
                sagaContext = event.sagaContext,
            )
            return append(record).thenApplyAsync {
                transition.performTransition(state, event)
                version = event.version
            }
        }
    }

    @PreDestroy
    override fun close() {
        synchronized(this) { writer.shutdown() }
        check(writer.awaitTermination(30, TimeUnit.SECONDS)) { "Payment journal did not drain" }
    }
}
