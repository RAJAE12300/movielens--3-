package ma.uemf.bigdata.kafka;

import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.serialization.StringSerializer;

import java.io.*;
import java.util.Properties;

/**
 * Producteur Kafka — MovieLens ratings.dat
 * Projet 4 — Personne A : Infrastructure & Ingestion de données
 *
 * Lit ratings.dat ligne par ligne et publie chaque entrée dans un topic Kafka
 * à débit configurable.
 *
 * Format d'entrée : UserID::MovieID::Rating::Timestamp
 *
 * Usage :
 *   hadoop jar movielens-projet4.jar ma.uemf.bigdata.kafka.RatingsProducer \
 *     <fichier> <topic> <debit_msg_sec> <bootstrap_servers>
 *
 * Exemple :
 *   hadoop jar movielens-projet4.jar ma.uemf.bigdata.kafka.RatingsProducer \
 *     data/ratings.dat movielens-ratings 1000 localhost:9092
 */
public class RatingsProducer {

    private static final String DEFAULT_FILE    = "data/ratings.dat";
    private static final String DEFAULT_TOPIC   = "movielens-ratings";
    private static final int    DEFAULT_RATE    = 1000;
    private static final String DEFAULT_SERVERS = "localhost:9092";

    // ── Configuration Kafka ───────────────────────────────────────────────────

    private static Properties buildProducerConfig(String servers) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,    servers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                  StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                  StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG,             "all");  // durabilité max
        props.put(ProducerConfig.RETRIES_CONFIG,          5);
        props.put(ProducerConfig.BATCH_SIZE_CONFIG,       16384);  // 16 KB
        props.put(ProducerConfig.LINGER_MS_CONFIG,        10);     // agrégation 10 ms
        props.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "gzip"); // réduit le réseau
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG,     10000);
        return props;
    }

    // ── Validation d'une ligne ratings.dat ───────────────────────────────────

    /**
     * Valide le format : UserID::MovieID::Rating::Timestamp
     * Retourne true si la ligne est correcte.
     */
    private static boolean isValidLine(String[] parts) {
        if (parts.length != 4) return false;
        try {
            Integer.parseInt(parts[0]);   // UserID
            Integer.parseInt(parts[1]);   // MovieID
            float r = Float.parseFloat(parts[2]); // Rating
            if (r < 1.0f || r > 5.0f) return false;
            Long.parseLong(parts[3]);     // Timestamp Unix
            return true;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    // ── Logique principale ────────────────────────────────────────────────────

    public static void produce(String filePath, String topic,
                               int ratePerSec, String servers) throws Exception {

        KafkaProducer<String, String> producer =
                new KafkaProducer<>(buildProducerConfig(servers));

        long delayMs = ratePerSec > 0 ? 1000L / ratePerSec : 0;
        long count  = 0;
        long errors = 0;

        System.out.printf("[Producer] Démarrage | fichier=%s | topic=%s | "
                + "débit=%d msg/sec | servers=%s%n",
                filePath, topic, ratePerSec, servers);

        try (BufferedReader br = new BufferedReader(
                new InputStreamReader(new FileInputStream(filePath), "ISO-8859-1"))) {

            String line;
            while ((line = br.readLine()) != null) {
                line = line.trim();
                if (line.isEmpty()) continue;

                String[] parts = line.split("::");
                if (!isValidLine(parts)) {
                    System.err.printf("[Producer] Ligne invalide ignorée : %s%n",
                            line.substring(0, Math.min(line.length(), 60)));
                    errors++;
                    continue;
                }

                // Clé = UserID (garantit l'ordre par utilisateur dans une partition)
                producer.send(new ProducerRecord<>(topic, parts[0], line),
                    (metadata, exception) -> {
                        if (exception != null) {
                            System.err.printf("[Producer] Erreur d'envoi : %s%n",
                                    exception.getMessage());
                        }
                    });

                count++;
                if (count % 50_000 == 0) {
                    producer.flush();
                    System.out.printf("[Producer] %,d ratings envoyés | %d erreurs%n",
                            count, errors);
                }

                if (delayMs > 0) {
                    Thread.sleep(delayMs);
                }
            }

        } catch (FileNotFoundException e) {
            System.err.printf("[Producer] ERREUR : fichier introuvable : %s%n", filePath);
            System.exit(1);
        } finally {
            producer.flush();
            producer.close();
            System.out.printf("[Producer] Arrêté | Total envoyé : %,d | Erreurs : %d%n",
                    count, errors);
        }
    }

    public static void main(String[] args) throws Exception {
        String filePath = args.length > 0 ? args[0] : DEFAULT_FILE;
        String topic    = args.length > 1 ? args[1] : DEFAULT_TOPIC;
        int    rate     = args.length > 2 ? Integer.parseInt(args[2]) : DEFAULT_RATE;
        String servers  = args.length > 3 ? args[3] : DEFAULT_SERVERS;
        produce(filePath, topic, rate, servers);
    }
}
