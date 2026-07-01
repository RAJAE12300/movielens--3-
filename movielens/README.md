# 🎬 MovieLens Big Data Recommender

> Moteur de recommandation de films basé sur le filtrage collaboratif item-based, construit sur une architecture Big Data complète : Kafka → HDFS → MapReduce → YARN.

![badge-hadoop](https://img.shields.io/badge/-Hadoop-66CCFF?style=flat-square&logo=apachehadoop&logoColor=black)
![badge-kafka](https://img.shields.io/badge/-Kafka-231F20?style=flat-square&logo=apachekafka&logoColor=white)
![badge-java](https://img.shields.io/badge/-Java-007396?style=flat-square&logo=openjdk&logoColor=white)
![badge-status](https://img.shields.io/badge/status-completed-brightgreen?style=flat-square)
![badge-grade](https://img.shields.io/badge/note-16.5%2F20-blue?style=flat-square)

## 🎯 Le problème

Les systèmes de recommandation (Netflix, Amazon, YouTube, Spotify) doivent traiter des volumes de données massifs pour proposer du contenu pertinent à chaque utilisateur. Ce projet implémente un moteur de recommandation complet sur le dataset **MovieLens 1M**, en respectant les contraintes d'une vraie architecture Big Data distribuée : chaînage de jobs, Combiner, Partitioner, et gestion de la tolérance aux pannes.

## 💡 La solution

Un pipeline **Item-Based Collaborative Filtering** : on mesure la similarité entre films à partir de leur co-occurrence dans les historiques de notation des utilisateurs, puis on calcule un score de recommandation personnalisé pour chaque utilisateur.

## 🏗️ Architecture

```
Producteur Kafka (RatingsProducer.java)
   lit ratings.dat → publie sur topic Kafka
            │
            ▼
Consommateur Kafka → HDFS (RatingsConsumerHDFS.java)
   commit manuel (at-least-once) → /movielens/ratings/year=YYYY/month=MM/
            │
            ▼
   ┌─────────────────────────────┐
   │  YARN — Pipeline orchestré   │
   │                               │
   │  Job 1a : groupement par user│
   │  Job 1b : matrice de         │
   │           co-occurrence      │
   │           (Combiner+Partitioner)│
   │           ↓                  │
   │  Job 2 : score de            │
   │          recommandation      │
   │           ↓                  │
   │  Job 3 (bonus) : top films   │
   │          par genre           │
   └─────────────────────────────┘
            │
            ▼
   Consultation Top-N (TopNConsultation.java)
```

## 🛠️ Stack technique

- **Ingestion** : Apache Kafka (producteur/consommateur Java)
- **Stockage** : HDFS, partitionné par `year=YYYY/month=MM` (data locality + tolérance aux pannes)
- **Traitement** : MapReduce (Java), avec Combiner et Partitioner personnalisés
- **Orchestration** : YARN
- **Dataset** : MovieLens 1M (GroupLens Research, Université du Minnesota) — 1 000 209 ratings, 6 040 utilisateurs, ~3 900 films

## 🧮 Algorithme

**Job 1 — Matrice de co-occurrence** : pour chaque paire de films (A, B) notés par un même utilisateur, on normalise l'ordre `(min(A,B), max(A,B))` pour éviter les doublons, puis on compte les co-occurrences.

**Job 2 — Score de recommandation** :

```
score(U, C) = Σ cooccurrence(F, C) × rating(U, F)   pour F ∈ films notés par U
```

**Job 3 (bonus)** — meilleurs films par genre, avec un seuil de 50 ratings minimum pour éviter les biais statistiques.

**Complexité** : pour un utilisateur ayant noté *k* films, `k(k-1)/2` paires sont générées → complexité `O(k²)` par utilisateur, parallélisable car indépendante entre utilisateurs.

## 📈 Résultats

- Pipeline exécuté sur l'intégralité du dataset : **294 495 747** enregistrements en entrée du Job 1
- Combiner : **151 543 796** paires combinées → **5 654 974** paires émises (réduction massive du volume de Shuffle)
- Job 1 terminé en **1040s**
- Exemple (utilisateur 1) : Top recommandation *American Beauty (1999)*, score 312798.0, cohérent avec l'historique
- Job 3 bonus : *Sanjuro (1962)* meilleur film Action (4.61/5, 69 ratings) vs *The Godfather* (4.52/5, 2223 ratings) — analyse du compromis représentativité/robustesse statistique
- **Note obtenue : 16.5/20**

## ⚠️ Limites identifiées

- Biais vers les films populaires
- Cold start pour les nouveaux utilisateurs et nouveaux films
- Scores bruts non normalisés par le nombre de ratings

## 🚀 Améliorations possibles

- Normaliser les scores, utiliser une similarité cosinus ou Pearson
- Intégrer les genres dans le calcul de similarité
- Ajouter une interface web
- Migrer vers Apache Spark

## 🚀 Installation

```bash
git clone https://github.com/TON_USERNAME/movielens-bigdata-recommender.git
cd movielens-bigdata-recommender

# Lancer le pipeline complet
hadoop jar target/projet4-personneB-1.0.jar ma.uemf.bigdata.mapreduce.job1.CoOccurrenceDriver \
  "/movielens/ratings/year=2000/month=12" \
  "/movielens/output/job1a_grouped" \
  "/movielens/output/job1b_cooccurrence"

hadoop jar target/projet4-personneB-1.0.jar ma.uemf.bigdata.mapreduce.job2.PipelineDriver \
  "/movielens/output/job1b_cooccurrence" \
  "/movielens/ratings/year=2000/month=12" \
  "/movielens/output/job2"

# Consulter le Top-5 pour l'utilisateur 1
hadoop jar target/projet4-personneB-1.0.jar ma.uemf.bigdata.mapreduce.job2.TopNConsultation \
  "/movielens/output/job2" 1 5
```

## 👥 Contributeurs

- Rajae Fdili
- Khadija Nachid Idrissi

*Projet réalisé dans le cadre du module Big Data — UEMF (EIDIA), année universitaire 2025–2026*

## 📄 Licence

MIT