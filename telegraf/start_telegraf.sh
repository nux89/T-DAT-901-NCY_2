
#!/bin/bash

# Activer le mode strict pour détecter les erreurs
set -euo pipefail

# Fonction pour vérifier si InfluxDB est prêt
function wait_for_influxdb() {
    echo "Attente de la disponibilité d'InfluxDB à $INFLUXDB_URL..."

    # Boucle jusqu'à ce qu'InfluxDB soit accessible
    while ! curl -s "$INFLUXDB_URL/health" | grep '"status":"pass"' > /dev/null; do
        echo "InfluxDB n'est pas encore prêt. Nouvelle vérification dans 5 secondes..."
        sleep 5
    done

    echo "InfluxDB est prêt."
}

# Vérifier que la configuration de Telegraf est présente
if [[ ! -f /etc/telegraf/telegraf.conf ]]; then
    echo "Erreur : Le fichier de configuration /etc/telegraf/telegraf.conf est manquant."
    exit 1
fi

# Attendre qu'InfluxDB soit prêt avant de démarrer Telegraf
wait_for_influxdb

# Lancer Telegraf en utilisant la configuration spécifiée
echo "Démarrage de Telegraf..."
exec telegraf --config /etc/telegraf/telegraf.conf
