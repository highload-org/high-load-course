package ru.quipy.payments.config

import com.zaxxer.hikari.HikariDataSource
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.ExperimentalCoroutinesApi
import org.springframework.stereotype.Component

@Component
@OptIn(ExperimentalCoroutinesApi::class)
class PaymentDispatchers(dataSource: HikariDataSource) {
    val eventStore = Dispatchers.IO.limitedParallelism(maxOf(1, dataSource.maximumPoolSize - 4))
}
