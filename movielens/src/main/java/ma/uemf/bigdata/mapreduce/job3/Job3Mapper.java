package ma.uemf.bigdata.mapreduce.job3;

import org.apache.hadoop.io.LongWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;

import java.io.*;
import java.net.URI;
import java.util.HashMap;
import java.util.Map;

/**
 * Job 3 (Bonus) — Mapper : Top films par genre
 * Projet 4 — Personne A
 *
 * Rôle : Jointure ratings.dat × movies.dat pour émettre (genre, movieInfo).
 *        movies.dat est distribué sur tous les nœuds via le Distributed Cache
 *        (petit fichier ~200 KB → chargé en mémoire dans setup()).
 *
 * Entrée  : Text "UserID::MovieID::Rating::Timestamp"   (ratings depuis HDFS)
 * Cache   : movies.dat distribué via Job.addCacheFile()
 * Sortie  : Text(Genre)  →  Text("MovieID|Title|Rating")
 */
public class Job3Mapper extends Mapper<LongWritable, Text, Text, Text> {

    /** Cache en mémoire : MovieID → [Title, Genre1, Genre2, ...] */
    private final Map<Integer, String[]> movieCache = new HashMap<>();

    private final Text outKey   = new Text();
    private final Text outValue = new Text();

    // ── Chargement de movies.dat (une seule fois par mapper) ─────────────────

    @Override
    protected void setup(Context context) throws IOException {
        URI[] cacheFiles = context.getCacheFiles();

        if (cacheFiles != null && cacheFiles.length > 0) {
            // Le fichier est disponible localement grâce au Distributed Cache
            // Le nom local est le fragment défini dans addCacheFile("...#movies.dat")
            loadMovies(new File("movies.dat"));
        } else {
            System.err.println("[Job3Mapper] AVERTISSEMENT : movies.dat absent du cache.");
        }

        System.err.printf("[Job3Mapper] %,d films chargés en mémoire.%n",
                movieCache.size());
    }

    /**
     * Lit movies.dat et remplit le cache.
     * Format : MovieID::Title::Genre1|Genre2|...
     */
    private void loadMovies(File file) throws IOException {
        if (!file.exists()) {
            System.err.println("[Job3Mapper] movies.dat introuvable : " + file.getAbsolutePath());
            return;
        }

        try (BufferedReader br = new BufferedReader(
                new InputStreamReader(new FileInputStream(file), "ISO-8859-1"))) {

            String line;
            while ((line = br.readLine()) != null) {
                line = line.trim();
                if (line.isEmpty()) continue;

                String[] parts = line.split("::", 3);
                if (parts.length != 3) continue;

                try {
                    int      movieId = Integer.parseInt(parts[0].trim());
                    String   title   = parts[1].trim();
                    String[] genres  = parts[2].trim().split("\\|");

                    // Stocker : [title, genre1, genre2, ...]
                    String[] data = new String[genres.length + 1];
                    data[0] = title;
                    for (int i = 0; i < genres.length; i++) {
                        data[i + 1] = genres[i].trim();
                    }
                    movieCache.put(movieId, data);

                } catch (NumberFormatException e) {
                    // Ligne de header ou ID invalide — ignorer
                }
            }
        }
    }

    // ── Map ───────────────────────────────────────────────────────────────────

    @Override
    protected void map(LongWritable key, Text value, Context context)
            throws IOException, InterruptedException {

        String line = value.toString().trim();
        if (line.isEmpty()) return;

        String[] parts = line.split("::");
        if (parts.length != 4) {
            context.getCounter("Job3", "LIGNES_INVALIDES").increment(1);
            return;
        }

        try {
            int   movieId = Integer.parseInt(parts[1].trim());
            float rating  = Float.parseFloat(parts[2].trim());

            String[] movieData = movieCache.get(movieId);
            if (movieData == null) {
                context.getCounter("Job3", "FILMS_ABSENTS_DU_CACHE").increment(1);
                return;
            }

            String title = movieData[0];

            // Émettre une paire par genre du film
            // Clé = genre, Valeur = "movieId|title|rating"
            for (int i = 1; i < movieData.length; i++) {
                String genre = movieData[i];
                if (genre != null && !genre.isEmpty()
                        && !genre.equalsIgnoreCase("(no genres listed)")) {

                    outKey.set(genre);
                    outValue.set(movieId + "|" + title + "|" + rating);
                    context.write(outKey, outValue);
                }
            }

        } catch (NumberFormatException e) {
            context.getCounter("Job3", "VALEURS_INVALIDES").increment(1);
        }
    }
}
