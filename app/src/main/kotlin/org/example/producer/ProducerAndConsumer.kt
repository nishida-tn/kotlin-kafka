package org.example.producer

import org.apache.kafka.clients.producer.KafkaProducer
import org.apache.kafka.clients.producer.ProducerConfig
import org.apache.kafka.clients.producer.ProducerRecord
import org.apache.kafka.clients.consumer.ConsumerConfig
import org.apache.kafka.clients.consumer.KafkaConsumer
import org.apache.kafka.common.serialization.StringDeserializer
import java.time.Duration
import java.util.Properties

class ProducerAndConsumer() {
    
    fun runProducer() {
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
                        println("Enviado: ${record.value()} para ${metadata.topic()} [ partition: ${metadata.partition()} | offset: ${metadata.offset()}]")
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


    fun runConsumer() {
        val props = Properties().apply {
            put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "host.docker.internal:9094")
            put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer::class.java.name)
            put(ConsumerConfig.GROUP_ID_CONFIG, "Y")
            put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest")
            put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "true")
        }

        val consumer = KafkaConsumer<String, String>(props)

        consumer.subscribe(listOf("teste"))

        println("Reading MSG")
        
        try {
            while (true) {
                val records = consumer.poll(Duration.ofMillis(10000))
                for (r in records) {
                    println("Recebido -> topic: ${r.topic()}, partition: ${r.partition()}")
                    println("Chave -> ${r.key()}, valor: ${r.value()} ")
                }
            }
        } catch (e: Exception) {
            e.printStackTrace()
        } finally {
            consumer.close()
            println("Consumer fechado!")
        }
    }

}
