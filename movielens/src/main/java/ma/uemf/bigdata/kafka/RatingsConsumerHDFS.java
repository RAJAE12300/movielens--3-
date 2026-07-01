package ma.uemf.bigdata.kafka;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.io.*;
import java.time.*;
import java.util.*;

/**
 * Consommateur Kafka → HDFS
 * Projet 4 — Personne A : Infrastructure & Ingestion de données
 *
 * Consomme les ratings depuis Kafka et les écrit dans HDFS avec
 * partitionnement temporel basé sur le timestamp Unix :
 *   /movielens/ratings/year=YYYY/month=MM/ratings_batch_NNNNNN.txt
 *
 * Usage :
 *   hadoop jar movielens-projet4.jar ma.uemf.bigdata.kafka.RatingsConsumerHDFS \
 *     <topic> <taille_batch> <bootstrap_servers>
 *
 * Exemple :
 *   hadoop jar movielens-projet4.jar ma.uemf.bigdata.kafka.RatingsConsumerHDFS \
 *     movielens-ratings 5000 localhost:9092
 */
public class RatingsConsumerHDFS {

    private static final String HDFS_BASE_PATH  = "/movielens/ratings";
    private static final int    DEFAULT_BATCH   = 5000;
    private static final String DEFAULT_TOPIC   = "movielens-ratings";
    private static final String DEFAULT_SERVERS = "localhost:9092";

    // ── Configuration Kafka Consumer ──────────────────────────────────────────

    private static Properties buildConsumerConfig(String servers) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                  servers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG,
                  "movielens-hdfs-writer");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                  StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                  StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,    "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG,   "false");  // commit manuel après flush HDFS
        props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG,     "500");
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG,   "30000");
        return props;
    }

    // ── Utilitaires HDFS ──────────────────────────────────────────────────────

    /**
     * Convertit un timestamp Unix en chemin HDFS partitionné par date.
     * Ex : 978300760 → /movielens/ratings/year=2000/month=12
     */
    private static String toHdfsPath(long timestampSec) {
        LocalDateTime dt = LocalDateTime.ofEpochSecond(
                timestampSec, 0, ZoneOffset.UTC);
        return String.format("%s/year=%d/month=%02d",
                HDFS_BASE_PATH, dt.getYear(), dt.getMonthValue());
    }

    /**
     * Écrit un batch de lignes dans HDFS.
     * Crée le répertoire si nécessaire puis dépose le fichier.
     */
    private static void flushBatch(FileSystem hdfs,
                                   String hdfsDir,
                                   List<String> lines,
                                   int batchId) throws IOException {
        if (lines.isEmpty()) return;

        Path dirPath  = new Path(hdfsDir);
        Path filePath = new Path(
                String.format("%s/ratings_batch_%06d.txt", hdfsDir, batchId));

        if (!hdfs.exists(dirPath)) {
            hdfs.mkdirs(dirPath);
        }

        try (FSDataOutputStream out  = hdfs.create(filePath, true);
             PrintWriter        writer = new PrintWriter(
                     new OutputStreamWriter(out, "UTF-8"))) {
            for (String line : lines) {
                writer.println(line);
            }
        }

        System.out.printf("[Consumer] Batch %06d → %s  (%,d enregistrements)%n",
                batchId, filePath, lines.size());
    }

    // ── Logique principale ────────────────────────────────────────────────────

    public static void consume(String topic, int batchSize,
                               String servers) throws Exception {

        Configuration hadoopConf = new Configuration();
        FileSystem hdfs = FileSystem.get(hadoopConf);

        KafkaConsumer<String, String> consumer =
                new KafkaConsumer<>(buildConsumerConfig(servers));
        consumer.subscribe(Collections.singletonList(topic));

        // pending : hdfsDir → liste de lignes en attente
        Map<String, List<String>> pending  = new HashMap<>();
        int  batchId = 0;
        long total   = 0;
        long errors  = 0;

        System.out.printf("[Consumer] Démarré | topic=%s | batchSize=%,d | servers=%s%n",
                topic, batchSize, servers);

        // Hook d'arrêt propre (Ctrl+C)
        final long[] stats = {0, 0}; // [total, errors] pour le hook
        Runtime.getRuntime().addShutdownHook(new Thread(() ->
            System.out.printf("[Consumer] Arrêt | Total traité : %,d | "
                    + "Batches HDFS : %d | Erreurs : %d%n",
                    stats[0], stats[1], stats[1])
        ));

        try {
            while (true) {
                ConsumerRecords<String, String> records =
                        consumer.poll(Duration.ofMillis(1000));

                for (ConsumerRecord<String, String> record : records) {
                    String line = record.value();
                    if (line == null || line.trim().isEmpty()) continue;
                    line = line.trim();

                    String[] parts = line.split("::");
                    if (parts.length != 4) {
                        errors++;
                        continue;
                    }

                    try {
                        long timestamp = Long.parseLong(parts[3]);
                        String hdfsDir = toHdfsPath(timestamp);

                        pending.computeIfAbsent(hdfsDir, k -> new ArrayList<>())
                               .add(line);
                        total++;

                        // Flush si le batch est plein
                        List<String> buf = pending.get(hdfsDir);
                        if (buf.size() >= batchSize) {
                            flushBatch(hdfs, hdfsDir, buf, batchId++);
                            // Commit uniquement après écriture HDFS réussie :
                            // garantit qu'un crash entre poll() et flush() ne perd pas de messages
                            consumer.commitSync();
                            pending.put(hdfsDir, new ArrayList<>());
                        }

                    } catch (NumberFormatException e) {
                        errors++;
                    }
                }
                stats[0] = total;
                stats[1] = errors;
            }

        } catch (Exception e) {
            System.err.printf("[Consumer] Erreur fatale : %s%n", e.getMessage());
        } finally {
            // Flush des données restantes avant arrêt
            for (Map.Entry<String, List<String>> entry : pending.entrySet()) {
                if (!entry.getValue().isEmpty()) {
                    flushBatch(hdfs, entry.getKey(), entry.getValue(), batchId++);
                }
            }
            // Commit final des offsets restants
            consumer.commitSync();
            consumer.close();
            hdfs.close();
            System.out.printf("[Consumer] Terminé | Total : %,d | Erreurs : %d%n",
                    total, errors);
        }
    }

    public static void main(String[] args) throws Exception {
        String topic   = args.length > 0 ? args[0] : DEFAULT_TOPIC;
        int batchSize  = args.length > 1 ? Integer.parseInt(args[1]) : DEFAULT_BATCH;
        String servers = args.length > 2 ? args[2] : DEFAULT_SERVERS;
        consume(topic, batchSize, servers);
    }
}