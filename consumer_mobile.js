const { Kafka } = require("kafkajs");



createConsumer();

async function createConsumer() {
  try {
    const kafka = new Kafka({
      clientId: "kafka_pub_sub_client",
      brokers: ["localhost:9092"],
    });

    const consumer = kafka.consumer({
      groupId: "mobile_encoder_consume_group",
    });

    console.log("Consumer'a bağlanılıyor...");
    await consumer.connect();
    console.log("Consumer'a bağlanıldı.");

    await consumer.subscribe({
      topic: "raw_video_topic",
      fromBeginning: true,
    });

    await consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        console.log(
          `Gelen mesaj: ${message.value.toString()} - partition: ${partition} - topic: ${topic}`
        );
      },
    });

    // consumer.disconnect() burada olmamalı, programı elle durdurana kadar dinlemeli
  } catch (error) {
    console.log("Bir hata oluştu.", error);
  }
}
