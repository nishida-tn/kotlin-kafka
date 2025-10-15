package org.example

import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import java.util.Properties

fun main() {
    val bootstrapServer = System.getenv("KAFKA_BOOTSTRAP") ?: "host.docker.internal:9092"

    val props = Properties().apply {
        put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServer)
        put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer")
        put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, "org.apache.kafka.common.serialization.StringSerializer")
        put(ProducerConfig.ACKS_CONFIG, "all")
    }


    val producer = KafkaProducer<String, String>(props)

    println(" Enviando menssagem...")

    try {
        for (i in 1..10) {
            val record = ProducerRecord("teste", "chave-$i", "Mensagem número $i")
            producer.send(record) { metadata, exception -> 
                if(exception == null) {
                    println("Enviado: ${record.value()} para ${metadata.topic()} [${metadata.partition()} | ${metadata.offset()}")
                } else {
                    println("Erro ao enviar a mensagem")
                }
            }
        }
    } finally {
        producer.flush()
        producer.close()
        println("Envio completo")
    }
}
