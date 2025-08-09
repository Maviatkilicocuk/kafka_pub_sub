const { Kafka } = require("kafkajs");

createTopic();

async function createTopic() {
  try {
    const kafka = new Kafka({
      clientId: "kafka_pub_sub_client",
      brokers: ["localhost:9092"],
    });

    const admin = kafka.admin();
    console.log("Kafka Broker'a bağlanılıyor...");
    await admin.connect();
    console.log("Kafka Broker'a bağlanıldı. Topic üretilecek.");
    await admin.createTopics({
      topics: [
        {
          topic: "raw_video_topic",
          numPartitions: 1,
        },
      ],
    });
    console.log("Topic başarılı bir şekilde oluşturulmuştur.");

    await admin.disconnect();
  } catch (error) {
    console.log("Bir hata oluştu.", error);
  } finally {
    process.exit(0);
  }
}
