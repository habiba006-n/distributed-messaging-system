# Authentification et sécurité

## Synthèse (reprise possible dans le rapport)

L'authentification repose sur des comptes dont le mot de passe est haché (PBKDF2-HMAC-SHA256,
100 000 itérations, sel aléatoire) et sur des jetons aléatoires de 128 bits, vérifiés par la
gateway à chaque connexion WebSocket et à chaque requête HTTP. Les autorisations sont appliquées
**côté serveur** et jamais seulement dans l'interface : seul l'expéditeur peut supprimer un message
pour tous, seuls les deux participants lisent leur historique et téléchargent un fichier, seul le
destinataire peut confirmer la livraison ou la lecture d'un message, et le blocage s'applique aux
messages, aux fichiers et à la livraison des messages déjà en file. Les entrées sont contrôlées
(requêtes SQL paramétrées, liste blanche d'extensions, taille limitée, nom de fichier assaini,
affichage par `textContent`). Ces propriétés sont couvertes par des tests automatiques.

Le projet reste toutefois un **prototype pédagogique** : les brokers n'ont pas d'authentification
et leurs ports sont publiés sur la machine hôte, les jetons n'expirent pas et apparaissent dans les
URL, le trafic n'est pas chiffré (pas de TLS) et les messages sont stockés en clair. Ces limites sont
assumées ; les corrections envisagées figurent en fin de document.

## Périmètre et hypothèses

- **Menaces considérées** : un utilisateur authentifié qui cherche à lire, modifier ou supprimer les
  données d'un autre ; un client sans compte qui appelle l'API du chat ; des entrées malveillantes
  (injection SQL, script dans un message ou dans un nom de file, fichier piégé ou énorme).
- **Hors périmètre** : un attaquant qui écoute ou modifie le réseau (aucun TLS), et un attaquant
  qui atteint directement les ports des brokers ou de PostgreSQL (voir « Limites »).
- Le système est prévu pour tourner en local, sur une machine de confiance.

## Mesures en place

| Domaine | Mesure | Vérification automatique |
|---|---|---|
| Mots de passe | Hachage PBKDF2-HMAC-SHA256, 100 000 itérations, sel aléatoire par compte, comparaison en temps constant ; jamais stockés en clair | `test_wrong_password_is_rejected`, `test_unknown_user_is_rejected` |
| Comptes | Nom unique, normalisé en minuscules ; mot de passe d'au moins 4 caractères | `test_registering_the_same_name_twice_is_rejected`, `test_usernames_are_case_insensitive`, `test_short_password_is_rejected` |
| Jetons | 128 bits aléatoires, stockés en base, différents à chaque connexion, vérifiés par `/verify` | `test_each_login_gives_a_different_token`, `test_verify_rejects_an_invalid_token`, `test_verify_rejects_an_empty_token` |
| Accès à la gateway | Jeton exigé pour le WebSocket, l'historique, le blocage, la suppression et les fichiers | `test_websocket_rejects_an_invalid_token`, `test_history_requires_a_valid_token`, `test_blocking_requires_a_valid_token`, `test_upload_requires_a_valid_token` |
| Confidentialité des conversations | L'historique est limité aux deux participants ; un étranger reçoit `404` (et non `403`) pour ne pas révéler l'existence d'un message | `test_history_is_private`, `test_only_the_sender_can_delete_for_everyone` |
| Suppression | « Pour tous » réservée à l'expéditeur ; une fois supprimé, un message n'est jamais livré et sa pièce jointe renvoie `410` | `test_only_the_sender_can_delete_for_everyone`, `test_a_deleted_message_is_never_delivered`, `test_attachment_of_a_deleted_message_is_gone` |
| Accusés | Seul le destinataire peut marquer un message livré ou lu | `test_only_the_recipient_can_acknowledge_a_message` |
| Blocage | Appliqué côté serveur aux messages, aux fichiers et à la livraison des messages déjà en file, dans les deux sens | `test_block_prevents_messages_in_both_directions`, `test_blocked_users_cannot_send_files` |
| Fichiers | Liste blanche d'extensions (pas de HTML, SVG ni exécutable), 10 Mo maximum contrôlés pendant la lecture, fichier vide refusé, nom d'origine réduit à son nom de base, stockage sous un nom aléatoire, téléchargement réservé à l'expéditeur et au destinataire | `test_unsupported_file_type_is_rejected`, `test_file_larger_than_10_mb_is_rejected`, `test_empty_file_is_rejected`, `test_file_name_is_sanitised`, `test_file_upload_and_download` |
| Injection SQL | Requêtes paramétrées (`%s`) partout, y compris pour les noms d'utilisateur et le texte des messages | `test_sql_injection_in_the_username_is_harmless`, `test_special_characters_are_kept_as_plain_text` |
| Injection de script (XSS) | Le texte des messages, les noms de fichier et les noms de file sont affichés avec `textContent`, jamais comme HTML (interface de chat et tableau de supervision) | revue du code des interfaces ; essai d'un nom de file `<img onerror=...>` sur le tableau de supervision : aucun script exécuté |
| Messages en file | Les messages mal formés sont écartés et acquittés au lieu de bloquer la file | revue de code |

## Limites connues (assumées)

| Limite | Conséquence | Piste de correction |
|---|---|---|
| **Les brokers n'ont aucune authentification** et leurs ports (8001 à 8003) sont publiés sur toutes les interfaces de la machine hôte | Toute personne qui atteint ces ports peut lire (donc consommer) les boîtes aux lettres `inbox-<nom>`, publier de faux messages et voir les noms des files | Ne pas publier ces ports (seule la gateway les atteint, sur le réseau interne de Docker), ou les lier à `127.0.0.1` ; ajouter une clé d'API entre services |
| Les jetons **n'expirent jamais** et la déconnexion ne les invalide pas côté serveur (elle ne vide que le navigateur) | Un jeton volé reste utilisable indéfiniment | Durée de vie courte, révocation à la déconnexion, jetons de rafraîchissement |
| Le jeton figure **dans les URL** (WebSocket, historique, téléchargements) | Il apparaît dans les journaux d'accès d'Uvicorn (vérifié) et dans l'historique du navigateur | En-tête `Authorization` ou cookie, jeton à usage unique pour les WebSocket |
| Aucune limite sur les tentatives de connexion | Un mot de passe peut être deviné par essais répétés | Limitation de débit par compte et par adresse, blocage temporaire |
| Mot de passe minimal de 4 caractères | Mots de passe faibles acceptés | Longueur minimale plus grande, liste de mots de passe courants |
| La liste des utilisateurs (`GET /users`) est publique | N'importe qui peut énumérer les comptes | Exiger un jeton pour cette route |
| Aucun chiffrement du trafic (HTTP et WS, pas de TLS) | Jetons et messages lisibles par qui écoute le réseau | Proxy inverse avec HTTPS, `wss://` |
| Messages et fichiers **en clair** dans PostgreSQL, SQLite et le volume des fichiers | Lisibles par quiconque accède aux volumes ou à la base | Chiffrement au repos ; chiffrement de bout en bout pour le contenu |
| Identifiants de la base (`chatpass`) écrits dans `docker-compose.yml` ; CORS ouvert à toutes les origines | Acceptable en local, pas en production | Secrets Docker ou variables d'environnement ; origines autorisées explicites |
| Type de fichier jugé sur l'extension, sans analyse du contenu ; les anciens formats Office (`.doc`, `.xls`, `.ppt`) peuvent contenir des macros ; pas d'en-tête `X-Content-Type-Options` | Un fichier piégé peut être déposé sous une extension autorisée | Contrôle du contenu réel, antivirus, en-tête `nosniff` |
| Pas de limite de longueur des messages, pas de vérification que le destinataire existe | Files et lignes inutiles, abus possible | Limite de taille, contrôle d'existence du destinataire |
| Pas de journal d'audit | Aucune trace des actions sensibles (blocage, suppression) | Journal d'audit en base |

## Priorités si le projet devait continuer

1. Fermer l'accès direct aux brokers (ports non publiés, authentification entre services).
2. Durée de vie et révocation des jetons, et limitation des tentatives de connexion.
3. HTTPS (`wss://`) devant la gateway, et jeton hors des URL.
4. Chiffrement au repos et gestion des secrets.