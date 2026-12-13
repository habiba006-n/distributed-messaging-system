# Résultats expérimentaux : coût de la réplication

## Protocole

- **Machine** : un seul PC sous Windows, Docker Desktop. Le client de mesure, les brokers
  et PostgreSQL partagent donc le même processeur.
- **Services arrêtés pendant les mesures** : `producer`, `consumer` et `gateway`, pour qu'ils
  ne perturbent pas la mesure.
- **Deux brokers comparés**, avec le même code et le même stockage SQLite sur disque :
  - `broker1` : réplique chaque message de façon synchrone vers `broker2` et `broker3`
    (3 copies) ;
  - `broker-solo` : aucun pair, donc aucune réplication (1 copie).
- **Charge** : 1000 messages par essai, envoyés par 1, 5 puis 10 producteurs simultanés
  (threads). Le débit est calculé sur la durée totale d'envoi, la latence est mesurée
  par message. La file est vidée entre deux séries (cette phase n'est pas mesurée).
- **Commandes** :

```
python benchmark.py                          # broker1 (répliqué)
python benchmark.py http://localhost:8004    # broker-solo (sans réplication)
```

Les essais sur broker1 et broker-solo ont été alternés (broker1, solo, broker1, solo)
pour que l'évolution de la charge de la machine ne favorise pas un seul des deux.
Le premier essai sur broker1 a été fait avant cette série.

## Essais bruts

Format : débit (msg/s) / latence moyenne (ms) / p95 (ms).

| Producteurs | broker1, essai 1 | broker1, essai 2 | broker1, essai 3 | solo, essai 1 | solo, essai 2 |
|---|---|---|---|---|---|
| 1 | 27,8 / 35,6 / 53,8 | 34,8 / 28,4 / 40,4 | 34,0 / 29,1 / 43,0 | 73,5 / 13,3 / 19,9 | 76,9 / 12,7 / 18,4 |
| 5 | 70,6 / 70,1 / 103,2 | 71,9 / 68,8 / 116,8 | 71,5 / 69,2 / 99,2 | 169,4 / 28,5 / 43,2 | 172,6 / 27,9 / 38,1 |
| 10 | 73,6 / 134,7 / 178,8 | 75,1 / 132,2 / 180,0 | 74,9 / 132,5 / 187,2 | 159,9 / 60,8 / 108,4 | 129,1 / 75,3 / 125,2 |

## Moyennes

| Producteurs | Débit broker1 | Débit solo | Rapport | Latence moy. broker1 | Latence moy. solo | Rapport | p95 broker1 | p95 solo |
|---|---|---|---|---|---|---|---|---|
| 1 | 32,2 msg/s | 75,2 msg/s | 2,3 | 31,0 ms | 13,0 ms | 2,4 | 45,7 ms | 19,1 ms |
| 5 | 71,3 msg/s | 171,0 msg/s | 2,4 | 69,4 ms | 28,2 ms | 2,5 | 106,4 ms | 40,7 ms |
| 10 | 74,5 msg/s | 144,5 msg/s | 1,9 | 133,1 ms | 68,0 ms | 2,0 | 182,0 ms | 116,8 ms |

Rapport = valeur de broker-solo divisée par celle de broker1 pour le débit, et l'inverse
pour la latence.

![Débit et latence](benchmark_results.png)

## Interprétation

1. **La réplication a un coût net et mesurable.** Avec les mêmes conditions de stockage,
   la réplication synchrone vers deux pairs divise le débit par 1,9 à 2,4 et multiplie la
   latence par 2,0 à 2,5. Avec un seul producteur, chaque message coûte environ 18 ms de plus
   (31,0 ms contre 13,0 ms), soit environ 9 ms par copie si l'on suppose que les deux copies
   se font l'une après l'autre (estimation, non mesurée séparément).
2. **C'est le prix de la tolérance aux pannes** : quand broker1 s'arrête, les messages déjà
   acceptés existent encore sur broker2 et broker3 (voir `tests/test_cluster.py`).
3. **Saturation.** broker1 plafonne vers 72 à 75 msg/s dès 5 producteurs : passer à 10
   producteurs double la latence sans augmenter le débit, les producteurs supplémentaires
   attendent seulement dans la file. broker-solo atteint son maximum (environ 170 msg/s)
   à 5 producteurs, puis le débit baisse à 10 producteurs.
4. **Cohérence des mesures.** La loi de Little (débit ≈ nombre de producteurs divisé par la
   latence moyenne) est vérifiée à moins de 4 % près pour toutes les moyennes, par exemple
   10 / 0,133 s ≈ 75 msg/s pour broker1. Les mesures sont donc cohérentes entre elles.

Hypothèse non vérifiée : le plafond de broker1 viendrait de ce que chaque message déclenche
trois écritures sur disque et trois requêtes HTTP (une du client, deux de réplication) sur
la même machine ; la baisse de broker-solo à 10 producteurs viendrait de la concurrence
entre threads et du verrou interne du broker. Aucune expérience ne l'a confirmé.

## Limites de l'évaluation

- **Une seule machine** : les brokers, le client et la base de données se disputent le même
  processeur. Les valeurs absolues ne seraient pas celles d'un vrai déploiement sur plusieurs machines.
- **Peu d'essais** (3 pour broker1, 2 pour broker-solo). Les essais sont proches, sauf
  broker-solo à 10 producteurs (129 à 160 msg/s), dont la moyenne est peu fiable.
- **Le coût du stockage sur disque n'est pas isolé** : il n'existe pas de mesure d'un broker
  en mémoire seule avec le code actuel. Les mesures de novembre, faites avec une version
  précédente du code et dans d'autres conditions, ne sont pas comparables.
- Seul l'envoi (publication) est mesuré. Les coûts de consommation et d'acquittement
  (qui est aussi répliqué) ne le sont pas.