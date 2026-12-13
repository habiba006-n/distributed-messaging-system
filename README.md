# Distributed Messaging System

Projet du module **Systèmes Répartis et Distribués** (Master d'Excellence, 2026).

Un système de messagerie distribué en deux couches :

1. **Un broker de messages écrit par nos soins**, déployé en 3 instances qui se répliquent
   mutuellement (messages et acquittements), avec stockage durable sur disque et basculement
   automatique des clients.
2. **Une application de chat** construite par-dessus : comptes utilisateurs, WebSocket,
   historique, statuts de livraison, blocage, suppression de messages et partage de fichiers.
   Les messages du chat voyagent par le broker, qui leur apporte sa tolérance aux pannes.

<p align="center">
  <img src="docs/images/accueil.png" alt="Page d'accueil" width="49%">
  <img src="docs/images/connexion.png" alt="Connexion" width="49%">
</p>
<p align="center"><em>Page d'accueil · Connexion</em></p>

## Sommaire

1. [Architecture](#1-architecture)
2. [Prérequis](#2-prérequis)
3. [Lancer le projet](#3-lancer-le-projet)
4. [Tests](#4-tests)
5. [Scénarios de panne](#5-scénarios-de-panne-démonstration)
6. [Mesures de performance](#6-mesures-de-performance)
7. [Limites connues](#7-limites-connues)
8. [Technologies](#8-technologies)
9. [Structure du dépôt](#9-structure-du-dépôt)
10. [Équipe](#10-équipe)

## 1. Architecture

```mermaid
flowchart TB
    B["Navigateur (frontend)"]
    G["Gateway :9100"]
    U["Service users :9000"]
    DB[("PostgreSQL")]
    subgraph C["Cluster de brokers : files en mémoire + SQLite"]
        direction LR
        B1["broker1 :8001"] <--> B2["broker2 :8002"] <--> B3["broker3 :8003"]
        B1 <--> B3
    end
    P["producer / consumer (file orders)"]
    D["dashboard.html"]
    B <-->|"WebSocket / HTTP"| G
    B -->|"inscription, connexion"| U
    G -->|"vérification du jeton"| U
    G -->|"historique, statuts"| DB
    U --> DB
    G <-->|"REST + basculement"| C
    P <--> C
    D -.->|"supervision"| C
    D -.-> G
    D -.-> U
```

| Service | Rôle | Port hôte |
|---|---|---|
| `broker1`, `broker2`, `broker3` | Brokers de messages, répliqués entre eux ; chacun garde ses messages dans son propre fichier SQLite | 8001, 8002, 8003 |
| `broker-solo` | Broker sans pair, **uniquement pour les mesures** (profil `bench`, non lancé par défaut) | 8004 |
| `producer` | Démonstration : envoie 500 messages dans la file « orders » (1 par seconde) | - |
| `consumer` | Démonstration : traite et acquitte les messages (2 s par message, simulé) | - |
| `postgres` | Comptes, jetons, historique, statuts, blocages, métadonnées des fichiers | non exposé |
| `users` | Inscription, connexion, vérification des jetons | 9000 |
| `gateway` | WebSocket du chat, pont vers les brokers, historique, fichiers, blocage, suppression | 9100 |

### Le broker

- **API REST** : publier (`POST /queues/{nom}/messages`), consommer
  (`GET /queues/{nom}/messages`, `404` si la file est vide), acquitter
  (`POST /messages/{id}/ack`), statistiques (`GET /stats`). Une vue en lecture seule
  (`GET /snapshot`) donne l'identifiant et une empreinte de chaque message en attente,
  pour comparer les brokers entre eux (voir `consistency_check.py`). `GET /export` fournit les
  messages en attente complets à un broker qui redémarre.
- **At-least-once** : un message consommé reste « en vol » jusqu'à son `ack`. Sans `ack`
  au bout de 10 secondes, il est remis en tête de la file.
- **Réplication entre pairs** : un message publié sur n'importe quel broker est copié de
  façon synchrone (délai maximal de 2 s par pair) vers les deux autres. Une copie porte
  déjà un identifiant : elle n'est pas répliquée à son tour, et un message dont
  l'identifiant est déjà connu est ignoré (`already_exists`).
- **Acquittements répliqués** : quand un message est acquitté sur un broker, les autres
  suppriment leur copie, ce qui évite de le traiter une seconde fois après un basculement.
- **Stockage durable** : chaque broker écrit le message dans son fichier SQLite avant de
  répondre, le supprime à l'acquittement et recharge ce qui reste au démarrage (les messages
  en vol non acquittés reviennent donc dans la file).
- **Resynchronisation au redémarrage** : un broker qui redémarre lit les messages en attente
  de ses pairs, ajoute ceux qu'il a manqués et retire ceux acquittés ailleurs (seulement si
  tous les pairs ont répondu, pour ne jamais perdre un message qu'il est seul à détenir).

- **Basculement côté clients** : le producer, le consumer et la gateway connaissent la liste
  des trois brokers et passent au suivant quand l'un ne répond plus (la gateway retient le
  dernier broker qui a répondu, le consumer ignore pendant 5 s un broker en panne).

### Le chat

- Chaque utilisateur a une **boîte aux lettres** dans les brokers : une file `inbox-<nom>`.
- **Envoi** : la gateway enregistre d'abord le message dans PostgreSQL (statut `SENT`, non
  publié), puis le publie dans la file du destinataire. Si aucun broker ne répond, une boucle
  de reprise le republie plus tard (toutes les 5 s, pour les messages de plus de 10 s).
- **Réception** : la gateway retire le message de la boîte du destinataire connecté, le
  pousse par WebSocket, puis l'acquitte auprès du broker. Un destinataire hors ligne
  retrouve ses messages à sa prochaine connexion. Un message déjà confirmé par le
  destinataire (statut `DELIVERED` ou `READ`) qui réapparaît dans sa file (nouvelle
  tentative, copie périmée d'un broker) est supprimé au lieu d'être livré une seconde fois.
- **Statuts** : `SENT`, `DELIVERED`, `READ`. Les deux derniers sont confirmés par
  l'application du destinataire (et non par le broker), enregistrés en base puis notifiés
  à l'expéditeur.
  | Indicateur | Statut | Signification |
  |---|---|---|
  | ○ cercle vide | `SENT` | message enregistré, pas encore reçu |
  | ◐ moitié orange, moitié blanc | `DELIVERED` | reçu, pas encore lu |
  | ● cercle orange plein | `READ` | lu par le destinataire |

- **Autres fonctions** : présence (en ligne / hors ligne), historique, blocage et
  déblocage, suppression « pour moi » ou « pour tous » (réservée à l'expéditeur), séparateurs
  de date, partage de fichiers (10 Mo maximum, liste d'extensions autorisées) avec aperçu
  et légende, recherche de contact, badge de messages non lus, mode clair / sombre.
- **Sécurité** : les droits (blocage, suppression, accès aux fichiers) sont vérifiés **côté
  serveur** ; les requêtes SQL sont paramétrées ; les mots de passe sont stockés hachés
  (PBKDF2-HMAC-SHA256, 100 000 itérations, sel aléatoire) ; le navigateur affiche les textes
  avec `textContent`, jamais en HTML. Les mesures, leurs tests et les limites sont détaillés
  dans [`SECURITY.md`](SECURITY.md).

### Parcours d'un message

Exemple avec broker1 arrêté :

```mermaid
sequenceDiagram
    participant A as Alice
    participant G as Gateway
    participant DB as PostgreSQL
    participant B1 as broker1 (arrêté)
    participant B2 as broker2
    participant B3 as broker3
    participant Bob
    A->>G: message (WebSocket)
    G->>DB: enregistrer (SENT, non publié)
    G-xB1: publier dans inbox-bob
    G->>B2: publier (basculement)
    B2->>B3: répliquer
    B2-->>G: published
    G->>DB: marquer publié
    G-->>A: message accepté ○
    G->>B2: consommer
    B2-->>G: message
    G->>Bob: pousser (WebSocket)
    G->>B2: ack
    B2->>B3: répliquer l'ack
    Bob->>G: reçu
    G->>DB: DELIVERED
    G-->>A: ◐
    Bob->>G: lu
    G->>DB: READ
    G-->>A: ●
```

### Aperçu de l'application

<p align="center">
  <img src="docs/images/contacts.png" alt="Liste des contacts" width="49%">
  <img src="docs/images/piece-jointe.png" alt="Aperçu d'une pièce jointe" width="49%">
</p>
<p align="center"><em>Liste des contacts · Aperçu d'une pièce jointe</em></p>
<p align="center">
  <img src="docs/images/chat-sombre.png" alt="Mode sombre" width="49%">
  <img src="docs/images/chat-clair.png" alt="Mode clair" width="49%">
</p>
<p align="center"><em>Mode sombre · Mode clair</em></p>
<p align="center">
  <img src="docs/images/blocage.png" alt="Contact bloqué" width="49%">
  <img src="docs/images/suppression.png" alt="Suppression d'un message" width="49%">
</p>
<p align="center"><em>Contact bloqué · Suppression d'un message</em></p>
<p align="center">
  <img src="docs/images/message-envoye.png" alt="Cercle vide : pas encore reçu" width="49%">
  <img src="docs/images/messages-lus.png" alt="Cercles pleins : lus" width="49%">
</p>
<p align="center"><em>Cercle vide : pas encore reçu · Cercles pleins : lus</em></p>

## 2. Prérequis

- **Docker Desktop** (avec Docker Compose) : suffisant pour lancer le système.
- **Git**.
- **Python 3.10+** : uniquement pour lancer les tests et les scripts de mesure depuis la
  machine hôte.

## 3. Lancer le projet

```
git clone <URL_DU_DEPOT>
cd <dossier-du-depot>
docker compose up -d --build
docker compose ps
```

Tous les services doivent être à l'état `Up` (et `postgres` en `healthy`). Le premier
lancement télécharge les images, ce qui peut prendre quelques minutes.

| Quoi | Où |
|---|---|
| **Application de chat** | ouvrir `frontend/index.html` dans le navigateur |
| **Tableau de bord de supervision** | ouvrir `dashboard.html` dans le navigateur |
| API des brokers | http://localhost:8001/docs (8002, 8003 de même) |
| API des utilisateurs | http://localhost:9000/docs |
| API de la gateway | http://localhost:9100/docs |

Arrêter le système : `docker compose down`. Les données sont conservées dans des volumes
(`pgdata`, `broker1-data`, `broker2-data`, `broker3-data`, `uploaded_files`).
Tout effacer, **y compris les comptes, l'historique et les fichiers** : `docker compose down -v`.

Voir le contenu de la base : `docker compose exec postgres psql -U chat -d chatdb`.

### Utiliser le chat

1. Ouvrir `frontend/index.html`, onglet **Créer un compte**, créer un compte.
2. Pour simuler un second utilisateur, ouvrir **un deuxième onglet** (la session est propre
   à chaque onglet) et créer un autre compte.
3. Choisir un contact dans la liste de gauche et écrire. Le bouton 📎 envoie un fichier ;
   le menu ⋮ du haut permet de bloquer un contact ; le menu ▾ d'un message permet de le supprimer.

### Démonstration de la file « orders »

`producer` et `consumer` illustrent le broker sans le chat. Le consumer est volontairement
plus lent que le producer : la file grandit (`http://localhost:8001/stats`). Pour répartir
la charge, lancer plusieurs consumers : `docker compose up -d --scale consumer=3`.

## 4. Tests

Installation des dépendances (de préférence dans un environnement virtuel) :

```
python -m venv venv
venv\Scripts\activate
python -m pip install -r requirements.txt
```

Lancer les 73 tests :

```
python -m pytest -v
```

| Fichier | Tests | Contenu | Besoin du système lancé |
|---|---|---|---|
| `tests/test_broker.py` | 13 | broker : publish, consume, FIFO, ack, doublons, redelivery, stockage durable, snapshot | non |
| `tests/test_integration.py` | 2 | brokers vivants, réplication d'un message | oui |
| `tests/test_users.py` | 14 | inscription, connexion, jetons, injection SQL | oui |
| `tests/test_gateway.py` | 31 | WebSocket, présence, livraison, accusés, historique, blocage, suppression, fichiers, protection contre les doublons | oui |
| `tests/test_cluster.py` | 6 | réplication, réplication des acquittements, panne de broker1, redémarrage d'un broker, cohérence entre brokers (cas normal et broker en retard) | oui |
| `tests/test_consistency.py` | 7 | logique de comparaison de `consistency_check.py` | non |

- Sans Docker : `python -m pytest tests/test_broker.py tests/test_consistency.py -v`.
- Les autres tests demandent `docker compose up -d`. Ceux de `test_users.py`,
  `test_gateway.py` et `test_cluster.py` sont ignorés (skipped) si le système ne tourne pas.
- Les tests créent des comptes dont le nom commence par `autotest` et les **suppriment à la
  fin** (via `docker compose exec postgres`).
- `test_cluster.py` **arrête puis relance broker1 et broker3** (environ 15 s chacun) : ne pas
  utiliser le chat pendant ce temps.
- Le résultat d'une exécution complète est enregistré dans `results/test_results.txt`.

## 5. Scénarios de panne (démonstration)

Observer `dashboard.html` pendant ces manipulations. Remettre en marche : `docker compose start <service>`.

| Panne simulée | Commande | Résultat attendu |
|---|---|---|
| Consumer arrêté | `docker compose stop consumer` | Les messages s'accumulent sans être perdus (`/stats`) ; ils sont traités au redémarrage |
| **Broker principal arrêté** | `docker compose stop broker1` | Producer, consumer et gateway passent à broker2 ; le chat continue (test automatique) |
| Deux brokers arrêtés | `docker compose stop broker1 broker2` | Les messages passent par broker3, avec des publications plus lentes |
| Trois brokers arrêtés | `docker compose stop broker1 broker2 broker3` | Le message est enregistré (cercle vide), puis publié au retour des brokers |
| Broker redémarré | `docker compose restart broker1` | Il recharge son fichier SQLite et se resynchronise avec ses pairs |
| Gateway arrêtée | `docker compose stop gateway` | Le navigateur affiche « Reconnexion... » et se reconnecte seul au redémarrage ; un message envoyé pendant la panne est marqué « non remis » et doit être renvoyé |
| Service users arrêté | `docker compose stop users` | Connexion, inscription et nouvelles connexions au chat impossibles |
| PostgreSQL arrêté | `docker compose stop postgres` | Les nouveaux messages ne peuvent plus être enregistrés (affichés « non remis ») ; comptes et historique indisponibles. Non couvert par un test automatique |

### Tableau de bord de supervision

Ouvrir `dashboard.html` dans le navigateur (le système doit tourner). La page interroge
directement les services toutes les 2 secondes et affiche :

- l'état de la gateway, du service users et de PostgreSQL (déduit : le service users lit la
  base à chaque appel de `/users`) ;
- pour chaque broker : temps de réponse, messages en attente, messages en cours de traitement,
  stockage durable et files les plus remplies ;
- la cohérence entre les brokers (la même comparaison que `consistency_check.py`, un écart
  n'étant signalé que s'il persiste à deux relevés consécutifs) ;
- un journal des événements (« broker1 ne répond plus », « broker1 est de nouveau disponible »,
  « Incohérence détectée »...).

C'est l'écran à montrer pendant les scénarios de panne ci-dessus.

<p align="center">
  <img src="docs/images/dashboard-ok.png" alt="Tous les services en ligne" width="49%">
  <img src="docs/images/dashboard-broker1-arrete.png" alt="broker1 arrêté" width="49%">
</p>
<p align="center"><em>Tous les services en ligne · broker1 arrêté</em></p>
<p align="center">
  <img src="docs/images/gateway-arretee.png" alt="Gateway arrêtée : reconnexion et message non remis" width="70%">
</p>
<p align="center"><em>Gateway arrêtée : reconnexion et message non remis</em></p>

### Vérification de la cohérence entre brokers

`consistency_check.py` compare, pour chaque file, l'identifiant et une empreinte du contenu de
chaque message en attente sur broker1, broker2 et broker3 (via `GET /snapshot`) :

```
python consistency_check.py
```

Résultat : `COHÉRENT` (code de sortie 0), `INCOHÉRENT` (code 1, avec la liste des messages
absents ou différents) ou `VÉRIFICATION IMPOSSIBLE` (code 2, moins de deux brokers joignables).
Une différence passagère (un acquittement encore en route entre deux brokers) est revérifiée
jusqu'à 4 fois avant d'être signalée.

Démonstration : arrêter `producer`, `consumer` et `gateway`, lancer le script (`COHÉRENT`),
arrêter broker3, publier quelques messages sur broker1, relancer broker3, relancer le script :
broker3 rattrape les messages manqués lors de sa resynchronisation ; s'il reste un écart,
il est listé. L'outil détecte les écarts mais ne les corrige pas.

## 6. Mesures de performance

À lancer depuis la machine hôte, avec `producer`, `consumer` et `gateway` arrêtés pour ne
pas fausser les mesures :

```
docker compose stop producer consumer gateway
python benchmark.py                                       # broker1 (répliqué)
docker compose --profile bench up -d broker-solo          # attendre environ 10 s
python benchmark.py http://localhost:8004                 # broker-solo (sans réplication)
docker compose --profile bench stop broker-solo
docker compose start producer consumer gateway
```

`benchmark.py` envoie 1000 messages avec 1, 5 puis 10 producteurs simultanés, puis vide la
file. `failover_test.py` envoie des messages pendant 60 s : arrêter broker1 avec
`docker compose stop broker1` pendant l'exécution pour observer le basculement.

Résultats du run 1 (une seule machine) :

| Producteurs | Débit avec réplication | Débit sans réplication | Rapport | Latence moyenne avec / sans |
|---|---|---|---|---|
| 1 | 36,7 msg/s | 86,2 msg/s | 2,3 | 27,0 ms / 11,3 ms |
| 5 | 59,1 msg/s | 172,3 msg/s | 2,9 | 83,9 ms / 28,2 ms |
| 10 | 57,3 msg/s | 141,5 msg/s | 2,5 | 173,4 ms / 69,2 ms |

<p align="center">
  <img src="docs/images/benchmark.png" alt="Débit et latence, avec et sans réplication" width="70%">
</p>
<p align="center"><em>Débit et latence, avec et sans réplication</em></p>

La réplication synchrone vers deux pairs divise le débit par 2,3 à 2,9 et multiplie la latence
par 2,4 à 3, en échange de la tolérance à la panne d'un broker. Détails et limites de la
méthode : [`results/benchmark_results.md`](results/benchmark_results.md).

`failover_test.py` a mesuré une **coupure de basculement de 0,26 s**. Les envois suivants
prennent environ 2 s, ce qui correspond au délai d'attente du pair arrêté.

<p align="center">
  <img src="docs/images/failover.png" alt="Sortie de failover_test.py" width="70%">
</p>
<p align="center"><em>Sortie de failover_test.py</em></p>

## 7. Limites connues

- **Réplication au mieux (best effort)** : si un pair est arrêté pendant une publication ou
  un acquittement, sa copie est manquante ou périmée jusqu'à son redémarrage et sa
  resynchronisation. `consistency_check.py` **détecte** les écarts restants mais ne les corrige
  pas. La gateway écarte un message déjà confirmé et l'interface filtre les doublons grâce à
  l'identifiant (garantie at-least-once).
- La réplication est synchrone : un pair lent ou en panne ralentit les publications
  (délai maximal de 2 s par pair).
- **Points de défaillance uniques** : la gateway, le service `users` et PostgreSQL n'existent
  qu'en une instance.
- La gateway interroge les brokers toutes les 0,5 s pour chaque utilisateur connecté (polling) :
  la charge augmente avec le nombre d'utilisateurs.
- Si un utilisateur ouvre plusieurs onglets, un message entrant n'arrive que dans l'un d'eux.
- Pas de limite de longueur des messages, et pas de vérification que le destinataire existe.
- Le jeton de connexion n'expire pas et apparaît dans l'URL du WebSocket et des téléchargements.
- Mots de passe de la base de données en clair dans `docker-compose.yml`, CORS ouvert à toutes
  les origines (projet pédagogique).
- Pas de groupes, de réponse à un message, de modification de message, de messages vocaux,
  de photo de profil ni de chiffrement de bout en bout.
- Les brokers n'ont pas d'authentification et leurs ports sont publiés sur la machine hôte.
- Les mesures viennent d'un seul run sur une seule machine.

## 8. Technologies

Python 3.10, FastAPI, Uvicorn, httpx, requests, psycopg2, PostgreSQL 16, SQLite, WebSocket,
python-multipart, Docker et Docker Compose, pytest, HTML / CSS / JavaScript.

Le broker, la gateway, le service utilisateurs et l'interface sont écrits par l'équipe ;
aucune bibliothèque de messagerie externe (RabbitMQ, Kafka...) n'est utilisée.

Outils d'assistance : une partie du code et de la documentation a été réalisée avec l'aide
d'un assistant d'IA (Claude, Anthropic). Le code a été relu, testé et expliqué par l'équipe.

## 9. Structure du dépôt

```
├── main.py               broker (API REST, réplication, stockage SQLite)
├── gateway.py            gateway du chat (WebSocket, historique, fichiers, blocage...)
├── users_service.py      comptes et jetons (PostgreSQL)
├── producer.py           démonstration : producteur
├── consumer.py           démonstration : consommateur
├── frontend/index.html   application de chat
├── dashboard.html        tableau de supervision (services, brokers, cohérence, journal)
├── benchmark.py          mesures de performance
├── consistency_check.py  vérification de la cohérence entre brokers
├── failover_test.py      mesure du basculement
├── docs/images/          captures et figures de ce README
├── docker-compose.yml    déploiement de tous les services
├── Dockerfile
├── requirements.txt
├── pytest.ini
├── SECURITY.md           sécurité : mesures en place, tests et limites
├── tests/                73 tests (voir section 4)
└── results/              résultats expérimentaux (mesures, figure, résultat des tests)
```

