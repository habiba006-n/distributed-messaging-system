# Distributed Messaging System

Projet du module **Systèmes Répartis et Distribués** (Master d'Excellence, 2026).

Un système de messagerie distribué : un **broker de messages écrit par nos soins**
(répliqué sur 3 instances, avec basculement automatique), et par-dessus une
**application de chat** (comptes utilisateurs, WebSocket, historique) qui utilise
ce broker pour transporter les messages.

## 1. Architecture

```
                 ┌───────────────┐   REST    ┌──────────────┐    ┌────────────┐
  Navigateur ──► │ Chat Gateway  │ ────────► │ Users Service│ ─► │ PostgreSQL │
  (frontend)     │ (WebSocket)   │ /verify   │  (FastAPI)   │    │ users,     │
  WebSocket      │   :9100       │           │    :9000     │    │ tokens,    │
                 └──────┬────────┘           └──────────────┘    │ messages   │
                        │ REST (failover)                        └─────▲──────┘
                        ▼                                              │
        ┌───────────┐  réplication  ┌───────────┐ ┌───────────┐        │
        │  broker1  │ ────────────► │  broker2  │ │  broker3  │   historique
        │  :8001    │ ────────────────────────► │ │  :8003    │   (gateway)
        └───────────┘               └───────────┘ └───────────┘
              ▲                                                  
   producer / consumer (démo "orders", mêmes brokers, avec basculement)
```

| Service | Rôle | Port hôte |
|---|---|---|
| `broker1` | Broker principal : reçoit les messages et les réplique vers broker2 et broker3 | 8001 |
| `broker2`, `broker3` | Brokers de secours (copies des messages) | 8002, 8003 |
| `producer` | Envoie 500 messages "orders" (démo) | - |
| `consumer` | Consomme et acquitte les messages "orders" (démo) | - |
| `postgres` | Base de données (comptes, jetons, historique) | non exposé |
| `users` | Inscription, connexion, vérification des jetons | 9000 |
| `gateway` | WebSocket du chat, pont vers les brokers, API d'historique | 9100 |

### Fonctionnement du broker

- **API REST** : publier (`POST /queues/{nom}/messages`), consommer
  (`GET /queues/{nom}/messages`), acquitter (`POST /messages/{id}/ack`),
  statistiques (`GET /stats`).
- **At-least-once** : un message consommé reste "en vol" jusqu'à son `ack`.
  Sans `ack` après 10 secondes, il est remis en tête de la file (redelivery).
- **Réplication** : chaque message publié sur broker1 est copié de façon
  synchrone vers broker2 et broker3.
- **Basculement (failover)** : les clients (producer, consumer, gateway)
  connaissent la liste des brokers et passent au suivant quand l'un ne répond
  plus. Ils mémorisent le dernier broker qui a fonctionné.

## 2. Prérequis

- **Docker Desktop** (avec Docker Compose) : suffisant pour lancer le système.
- **Git**.
- **Python 3.10+** : uniquement pour lancer les tests et les scripts de mesure
  depuis la machine hôte.

## 3. Lancer le projet

```
git clone <URL_DU_DEPOT>
cd <dossier-du-depot>
docker compose up -d --build
docker compose ps
```

Tous les services doivent être à l'état `Up` (et `postgres` en `healthy`).
Le premier lancement télécharge les images, ce qui peut prendre quelques minutes.

Ensuite :

| Quoi | Où |
|---|---|
| **Application de chat** | ouvrir `frontend/index.html` dans le navigateur |
| **Tableau de bord des brokers** | ouvrir `dashboard.html` dans le navigateur |
| Documentation API du broker | http://localhost:8001/docs |
| Documentation API des utilisateurs | http://localhost:9000/docs |

Arrêter le système : `docker compose down`
(les données PostgreSQL sont conservées dans le volume `pgdata`).
Tout effacer, y compris les données : `docker compose down -v`.

### Utiliser le chat

1. Ouvrir `frontend/index.html`, onglet **Register**, créer un compte.
2. Pour simuler deux utilisateurs, ouvrir une **seconde fenêtre de navigation
   privée** (sinon les deux comptes partagent le même jeton) et créer un second compte.
3. Choisir un contact dans la liste de gauche et envoyer un message.
   Un contact hors ligne reçoit ses messages à sa prochaine connexion.

## 4. Tests

Installation des dépendances (de préférence dans un environnement virtuel) :

```
python -m venv venv
venv\Scripts\activate
python -m pip install -r requirements.txt
```

Lancer les tests :

```
python -m pytest tests -v
```

- `tests/test_broker.py` : tests fonctionnels du broker (publish, consume, FIFO,
  ack, redelivery). Ne nécessite pas Docker.
- `tests/test_integration.py` : vérifie que les 3 brokers répondent et qu'un message
  publié sur broker1 est répliqué sur broker2 et broker3. **Nécessite que le système
  soit lancé** (`docker compose up -d`).

Test de bout en bout du chat (nécessite les comptes `leila` et `sara`, mot de
passe `1234`, à créer d'abord via l'inscription) :

```
python test_ws.py
```

## 5. Scénarios de panne (démonstration)

Observer le tableau de bord (`dashboard.html`) pendant ces manipulations.

| Panne simulée | Commande | Résultat attendu |
|---|---|---|
| Consumer arrêté | `docker compose stop consumer` | Les messages s'accumulent sans être perdus (`/stats`) ; ils sont traités au redémarrage |
| **Broker principal arrêté** | `docker compose stop broker1` | Producer, consumer et gateway basculent vers broker2 ; le chat continue |
| Gateway arrêtée | `docker compose stop gateway` | Le navigateur affiche "Reconnecting..." et se reconnecte seul au redémarrage |
| PostgreSQL arrêté | `docker compose stop postgres` | Le chat continue ; l'historique n'est plus enregistré ; les connexions sont impossibles |
| Service users arrêté | `docker compose stop users` | Connexion impossible ; message d'erreur dans la page |

Remettre en marche : `docker compose start <service>`.

Un broker redémarré revient **vide** (les messages sont en mémoire).

## 6. Mesures de performance

À lancer depuis la machine hôte, avec `producer` et `consumer` arrêtés
(`docker compose stop producer consumer`) pour ne pas fausser les mesures :

```
python benchmark.py
python failover_test.py
```

- `benchmark.py` envoie 1000 messages avec 1, 5 puis 10 producteurs simultanés
  (par défaut sur broker1 : modifier la variable `BROKER` pour mesurer broker2,
  qui ne réplique pas).
- `failover_test.py` envoie des messages pendant 60 secondes ; arrêter broker1
  avec `docker compose stop broker1` pendant l'exécution pour observer le
  basculement.

Résultats mesurés sur une seule machine (une exécution par cas, donc indicatifs) :

| Producteurs | Avec réplication (broker1) | Sans réplication (broker2) |
|---|---|---|
| 1 | 19,9 msg/s, 49,5 ms | 50,6 msg/s, 19,2 ms |
| 5 | 42,4 msg/s, 116,3 ms | 113,7 msg/s, 42,3 ms |
| 10 | 42,3 msg/s, 233,8 ms | 91,8 msg/s, 104,8 ms |

## 7. Limites connues

- Les messages des brokers sont **en mémoire** : un broker redémarré perd ses messages.
- L'acquittement (`ack`) et la consommation **ne sont pas répliqués** : après un
  basculement, un message déjà traité peut l'être une seconde fois (at-least-once).
- Pas d'élection de leader : si broker1 tombe, plus aucune réplication n'a lieu.
- La gateway et PostgreSQL existent en **une seule instance** (points de défaillance uniques).
- Le jeton de connexion n'expire pas et transite dans l'URL du WebSocket.
- Pas de groupes, de pièces jointes ni de chiffrement.
- Mots de passe de la base de données en clair dans `docker-compose.yml` (projet pédagogique).

## 8. Technologies

Python 3.10, FastAPI, Uvicorn, httpx, requests, psycopg2, PostgreSQL 16,
WebSocket, Docker et Docker Compose, pytest, HTML/CSS/JavaScript.

Le broker, la gateway et le service utilisateurs sont écrits par l'équipe ;
aucune autre bibliothèque de messagerie n'est utilisée.

## 9. Équipe

| Membre | Responsabilités |
|---|---|
| [Nasyr_habiba] | [à compléter] |
| [Hamdi_rania] | [à compléter] |