
# Documentation Grafana

## 1. Architecture de la Solution

Notre solution de monitoring utilise :

- Prometheus : Collecte et stockage des métriques
- Node Exporter : Exposition des métriques système
- Grafana : Visualisation des données

## 2. Configuration des Services

### 2.1 Docker Compose

Les services sont configurés dans le fichier compose.yaml avec :

- Grafana : Interface de visualisation (port 3000)
- Prometheus : Collecteur de métriques (port 9090)
- Node Exporter : Exposition des métriques système (port 9100)

### 2.2 Configuration Prometheus

Le fichier prometheus.yml contient :

- Intervalle de collecte : 15s
- Jobs configurés : kafka, spark, node

// ... existing code ...

## 3. Configuration de Grafana

### 3.1 Accès à l'Interface

- **URL** : <http://localhost:3000>
- **Identifiants par défaut** :
  - Username : admin
  - Password : admin_password

### 3.2 Configuration des Sources de Données

1. Aller dans Configuration > Data Sources
2. Cliquer sur Add data source
3. Sélectionner Prometheus
4. Configurer :
   - URL : <http://prometheus:9090>
   - Access : Server (default)
5. Cliquer sur "Save & Test"

### 3.3 Création des Dashboards

#### Dashboard Système

Pour créer un nouveau dashboard :

1. Cliquer sur Create > Dashboard
2. Add new panel pour chaque métrique

##### CPU Usage

- **Requête** :

  ```promql
  100 - (avg by (instance) (irate(node_cpu_seconds_total{mode="idle"}[5m])) * 100)
  ```

- Type : Graph
- Unité : Percent (0-100)

##### Memory Usage

- **Requête** :

  ```promql
  100 * (1 - ((node_memory_MemAvailable_bytes) / (node_memory_MemTotal_bytes)))
  ```

- Type : Graph
- Unité : Percent (0-100)

##### Disk Usage

- **Requête** :

  ```promql
  100 - ((node_filesystem_avail_bytes{mountpoint="/"} * 100) / node_filesystem_size_bytes{mountpoint="/"})
  ```

- Type : Graph
- Unité : Percent (0-100)

## 4. Maintenance

### 4.1 Sauvegarde

Les données Grafana sont stockées dans :

- `./grafana-data/storage`
- `./grafana-data/grafana.ini`

### 4.2 Logs

Pour consulter les logs :

bash
docker-compose logs -f grafana
docker-compose logs -f prometheus
docker-compose logs -f node-exporter

## 5. Bonnes Pratiques

### Sécurité

- Changer les mots de passe par défaut
- Limiter l'accès réseau aux services de monitoring

### Performance

- Ajuster scrape_interval selon les besoins
- Monitorer la consommation des ressources

### Maintenance

- Sauvegarder régulièrement la configuration
- Mettre à jour les images Docker

## 6. Troubleshooting

### Problèmes Courants

#### Prometheus ne collecte pas les données

- Vérifier la configuration réseau
- Vérifier les logs Prometheus
- Vérifier l'accessibilité des endpoints

#### Grafana ne montre pas de données

- Vérifier la connexion à Prometheus
- Vérifier la syntaxe des requêtes
- Vérifier les permissions
