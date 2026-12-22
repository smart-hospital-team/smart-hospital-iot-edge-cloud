# Broker MQTT Mosquitto (développement local)

| | |
|---|---|
| **Version** | Mosquitto **2.0.23** (image officielle `docker.io/library/eclipse-mosquitto`) |
| **Digest figé** | `sha256:6a332cc7a8dbe011cbc076180cbb76b37c6f0f55809682ea08e7980ef0112ad9` (index multi-architecture) |
| **Date** | 2026-12-18 (J2.3) |
| **Statut** | jalon J2.3 **validé** le 2026-12-18 |
| **Usage** | **développement local uniquement** : accès anonyme, port lié à `127.0.0.1` |
| **Fichiers** | [`compose.yaml`](../compose.yaml), [`infra/mosquitto/mosquitto.conf`](../infra/mosquitto/mosquitto.conf) |
| **Décisions** | D72 à D76 de [`DECISION_LOG.md`](DECISION_LOG.md) (section J), en plus de D30, D31, D45 et D69 à D70 |

Ce broker relie le simulateur IoT (`docs/simulateur.md`) à l'Edge (D24, D25). L'Edge minimal de J2.5.1 (`docs/edge.md`) s'y abonne en QoS 1, avec une session persistante, au seul topic `smart-hospital/v2/devices/+/vitals`. Il accuse chaque message après l'avoir écrit de façon durable. Kafka n'est pas encore développé.

---

## 1. Commandes

Prérequis : Docker Desktop (testé avec Docker Engine 29.8.2 et Docker Compose v5.5.1, sous Windows).

```bash
docker compose up -d --wait        # démarre le broker et attend l'état « healthy » (environ 2 s)
docker compose ps                  # état : « Up … (healthy) », 127.0.0.1:1883->1883/tcp
docker compose logs -f mosquitto   # journal du broker (sortie standard)
docker compose restart mosquitto   # redémarrage propre : la persistance est sauvegardée
docker compose down                # arrêt ; le volume de persistance est CONSERVÉ
docker compose down -v             # arrêt ET suppression du volume (sessions et files perdues)
```

Publication réelle depuis le simulateur (voir `docs/simulateur.md`) :

```bash
# Essai court, accéléré : publié sous smart-hospital-test/ (D69, D72)
.venv/Scripts/python -m simulator --output-mode mqtt --speed 10 --max-ticks 5

# Run nominal (vitesse 1.0, 8 min) : publié sous smart-hospital/
.venv/Scripts/python -m simulator --output-mode mqtt
```

## 2. Image : version et digest (D73)

| Élément | Valeur |
|---|---|
| Image | `docker.io/library/eclipse-mosquitto` (Docker Official Image) |
| Étiquette | `2.0.23` (l'étiquette `2.0` désignait la même image au moment du relevé) |
| Version vérifiée | `mosquitto -h` : `mosquitto version 2.0.23` ; variable `VERSION=2.0.23` ; libellé `org.opencontainers.image.version=2.0.23` |
| **Digest de l'index** (figé dans `compose.yaml`) | `sha256:6a332cc7a8dbe011cbc076180cbb76b37c6f0f55809682ea08e7980ef0112ad9` |
| Manifeste `linux/amd64` | `sha256:c33ca2d1b3d00bd5fd96a168558c489ed8ef1e4c9ae36a06031b77edf8499035` |
| Image de base | `alpine:3.24` |
| Construction | 2026-11-17 ; révision source `32079a6019fcd80e3fb9ba99efaf03a12787a0f5` (`docker/2.0-openssl`) |
| Relevé | 2026-12-17, 23:58 UTC (`docker pull`, `docker buildx imagetools inspect`) |

`compose.yaml` référence l'image par **étiquette et digest** : `eclipse-mosquitto:2.0.23@sha256:6a332cc7…`. Docker utilise alors le digest et ignore l'étiquette, qui n'est conservée que pour la lisibilité. Le digest de l'index couvre toutes les architectures publiées.

**Attention** : l'étiquette `eclipse-mosquitto:2` (comme `latest`) désigne désormais la branche **2.1** (2.1.4 observée le 2026-12-17). Elle ne doit pas être utilisée ici.

**Mettre à jour la version** (nouvelle 2.0.x) :
1. `docker pull eclipse-mosquitto:2.0`, puis `docker image inspect eclipse-mosquitto:2.0` pour relever `VERSION` et `RepoDigests` ;
2. remplacer l'étiquette et le digest dans `compose.yaml`, ce document et D73 ;
3. `docker compose up -d --wait`, puis relancer les tests d'intégration (§ 7).

## 3. Configuration

### 3.1 `compose.yaml`

| Élément | Valeur | Raison |
|---|---|---|
| Projet | `smart-hospital-dev` (clé `name:`) | nom explicite, indépendant du nom du dossier |
| Conteneur | `smart-hospital-dev-mosquitto-1` | nommé par Compose |
| Port | `127.0.0.1:1883:1883` | **liaison locale uniquement** (§ 4) |
| Configuration | `./infra/mosquitto/mosquitto.conf` → `/mosquitto/config/mosquitto.conf`, **lecture seule** | le conteneur ne peut pas la modifier |
| Persistance | volume **nommé** `smart-hospital-dev_mosquitto-data` → `/mosquitto/data` | survit à `docker compose down` et aux redémarrages |
| `/mosquitto/log` | `tmpfs` | l'image déclare `VOLUME /mosquitto/log` ; sans ce `tmpfs`, chaque conteneur créerait un volume anonyme inutilisé (les logs vont sur stdout) |
| Healthcheck | `mosquitto_sub -h 127.0.0.1 -p 1883 -t '$SYS/broker/version' -C 1 -W 3` ; intervalle 10 s, délai 5 s, 3 essais, `start_period` 10 s, `start_interval` 1 s | vérifie une vraie connexion MQTT et la distribution d'un message (topic `$SYS` retenu), pas seulement que le processus tourne |
| Redémarrage automatique | aucun | le broker de développement ne démarre que sur demande |

Au démarrage, le journal affiche `chown: /mosquitto/config/mosquitto.conf: Read-only file system`. Ce message est **bénin** : le script d'entrée de l'image tente un `chown -R /mosquitto`, qui ignore son propre échec (`|| true`), et le fichier est volontairement monté en lecture seule.

### 3.2 `infra/mosquitto/mosquitto.conf`

| Directive | Valeur | Rôle |
|---|---|---|
| `listener` | `1883` | écoute sur toutes les interfaces **du conteneur** (nécessaire à la redirection de port de Docker) ; l'exposition côté hôte est limitée par `compose.yaml` |
| `allow_anonymous` | `true` | acceptable **uniquement** avec la liaison `127.0.0.1` (§ 4) |
| `persistence` / `persistence_location` | `true` / `/mosquitto/data/` | sessions persistantes, abonnements et messages en file sauvegardés à l'arrêt normal et toutes les 1 800 s (`autosave_interval` par défaut) |
| `max_queued_messages` | `100000` | file QoS 1 par client (1 000 par défaut, au-delà Mosquitto **abandonne** les messages). 100 000 > 25 493 messages d'un passage. **Justification corrigée (J2.4.1-B, D101)** : avec la boucle (`--loops`), un abonné à session persistante lent ou déconnecté peut dépasser cette file pendant un run long (environ 31 min de retard à 53 msg/s, 94 s à vitesse 20) ; le simulateur ne le voit pas, car le PUBACK signifie « reçu par le broker ». C'est l'Edge qui détectera la perte par les trous de `sequence`. La configuration n'est pas modifiée |
| `log_dest` / `log_type` | `stdout` / `error`, `warning`, `notice`, `information` | `docker compose logs` ; les connexions et déconnexions sont journalisées |

## 4. Sécurité

- Le port 1883 n'est publié **que sur `127.0.0.1`** : le broker n'est pas joignable depuis le réseau. Docker l'a confirmé (`HostIp: 127.0.0.1`).
- L'accès **anonyme** n'est acceptable qu'avec cette liaison locale. **Ne jamais** publier ce port sur `0.0.0.0` ni réutiliser cette configuration pour un broker partagé. Un tel broker exigerait authentification et TLS, ce qui n'est pas conçu à ce stade.
- La configuration est montée en lecture seule ; le conteneur tourne avec l'utilisateur `mosquitto` (uid 1883) de l'image.

## 5. Topics (D30, D69, D72)

| Vitesse du run | Racine | Topic |
|---|---|---|
| `1.0` (nominal) | `smart-hospital/` | `smart-hospital/v2/devices/{device_id}/vitals` |
| toute autre valeur (test) | `smart-hospital-test/` | `smart-hospital-test/v2/devices/{device_id}/vitals` |

- L'Edge écoutera **exclusivement** `smart-hospital/v2/devices/+/vitals` (D72, point 2 de D70, validés ; segment `v2` depuis le contrat 2.0.0, D92). Les mesures de J2.3 ci-dessous ont été faites avec le contrat V1, sous `…/v1/…`.
- Le rejet complémentaire des messages `simulation.speed != 1.0` par l'Edge et l'instance séparée pour les flux de test restent **proposés** (points 3 et 4 de D70).
- Publication : QoS 1, `retain = false` (D31). Aucun message n'est retenu par le broker sous ces racines.

## 6. Comportement du client du simulateur

Voir `docs/simulateur.md`, § 6 ter. En bref : connexion initiale bornée par `--connect-timeout`, reconnexion automatique (1 s doublé, plafonné à 10 s), renvoi à l'identique des messages QoS 1 non acquittés après une coupure, d'où des **doublons possibles** que l'Edge supprime sur `message_id` (D56), et compteurs dans `stats.mqtt` du manifeste.

## 7. Tests d'intégration (D75)

`tests/integration/test_mqtt_integration.py` : **désactivés par défaut** (ignorés), activés par `SMART_HOSPITAL_MQTT_IT=1`. Si la variable est définie et que le broker est injoignable, le module **échoue** (`setUpModule`) avec un message explicite.

```bash
docker compose up -d --wait
SMART_HOSPITAL_MQTT_IT=1 .venv/Scripts/python -m unittest discover -s tests -p "test_mqtt_integration.py" -v

# Seulement les tests courts (sans rejeu complet ni redémarrage du broker) :
SMART_HOSPITAL_MQTT_IT=1 .venv/Scripts/python -m unittest discover -s tests -p "test_mqtt_integration.py" -v \
    -k BrokerConnectionTest -k PublishReceiveTest -k ShortReplayTest
```

Ordre d'exécution imposé (`load_tests`) : tests courts d'abord, puis rejeu complet, puis redémarrage du broker. Certains tests pilotent le broker avec `docker compose stop`, `restart` et `up`, et le laissent démarré et healthy à la fin.

| Classe | Vérifie |
|---|---|
| `BrokerConnectionTest` | connexion et déconnexion ; arrêt du thread réseau ; déconnexion volontaire non comptée |
| `PublishReceiveTest` | octets reçus identiques aux octets publiés (message du contrat, 2.0.0 depuis J2.4.1-A, 256 valeurs d'octet, UTF-8, 64 Kio aléatoires) ; QoS 1 ; aucun message retenu pour un abonné tardif (avec un témoin `retain=True` qui prouve la sensibilité du test) ; `flush()` attend tous les accusés avant la déconnexion |
| `ShortReplayTest` | rejeu de 5 tops (265 messages) à vitesse 10 par la ligne de commande : octets, topics, schéma, manifeste, rien sous `smart-hospital/` |
| `BrokerUnavailableTest` | port fermé, serveur muet (pas de CONNACK : `--connect-timeout` respecté, `DISCONNECT` puis fermeture de la socket) et broker arrêté avec Docker : code 2, aucun manifeste, aucun thread résiduel |
| `FullReplayTest` | **25 493 messages** à vitesse 100 sous `smart-hospital-test/` : tous reçus, octets identiques, ordre conservé par appareil, schéma valide, **aucun message sous `smart-hospital/`** |
| `BrokerRestartTest` | `docker compose restart` pendant un rejeu à vitesse 20 : reconnexion, 25 493 messages acquittés et reçus (abonné à session persistante), doublons comptés, `stats.mqtt` |

Les octets publiés sont relevés par `TeePublisher`, qui enveloppe le véritable `MqttPublisher` de la ligne de commande sans rien modifier. Chaque test écrit un bilan `[IT] …` sur la sortie d'erreur.

**Résultats du 2026-12-18** (Windows 11, Docker Desktop 4.94.0) : 10 tests d'intégration réussis, à chaque exécution. Le rejeu complet a été exécuté quatre fois, avec des résultats identiques.

| Essai | Publiés | Acquittés | Reçus | Uniques | Doublons | Manquants | Reconnexions |
|---|---|---|---|---|---|---|---|
| Rejeu complet, vitesse 100 | 25 493 | 25 493 | 25 493 | 25 493 | 0 | 0 | 0 |
| Redémarrage du broker, vitesse 20 (essai 1) | 25 493 | 25 493 | 25 505 | 25 493 | 12 | 0 | 1 (coupure d'environ 1 s) |
| Redémarrage du broker, vitesse 20 (essai 2) | 25 493 | 25 493 | 25 506 | 25 493 | 13 | 0 | 1 |
| Redémarrage du broker, vitesse 20 (essai 3) | 25 493 | 25 493 | 25 511 | 25 493 | 18 | 0 | 1 |
| Redémarrage du broker, vitesse 20 (essai 4, clôture) | 25 493 | 25 493 | 25 496 | 25 493 | 3 | 0 | 1 |

## 8. Dépannage

| Symptôme | Cause probable | Action |
|---|---|---|
| `docker compose up` : port 1883 déjà utilisé | un autre broker ou conteneur écoute sur 1883 | l'arrêter, ou changer le port publié dans `compose.yaml` et `--broker-port` |
| Connexion lente (environ 2 s) | `--broker-host localhost` : Windows essaie d'abord `::1`, non publié | utiliser `127.0.0.1` (défaut du simulateur, D76) |
| Simulateur : code 2, « connexion MQTT impossible » | broker arrêté | `docker compose up -d --wait` |
| Messages en file indésirables, sessions persistantes oubliées | état conservé dans le volume | `docker compose down -v` puis `up` (efface toute la persistance) |
