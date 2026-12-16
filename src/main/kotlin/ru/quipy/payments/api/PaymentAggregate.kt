package ru.quipy.payments.api

import ru.quipy.core.annotations.AggregateType
import ru.quipy.domain.Aggregate
import java.util.UUID

@AggregateType(aggregateEventsTableName = "aggregate-payment")
class PaymentAggregate : Aggregate

internal fun newPaymentId(timestampMillis: Long = System.currentTimeMillis()): UUID {
    val random = UUID.randomUUID()
    val high = (timestampMillis shl 16) or 0x7000L or (random.mostSignificantBits and 0xFFFL)
    return UUID(high, random.leastSignificantBits)
}
