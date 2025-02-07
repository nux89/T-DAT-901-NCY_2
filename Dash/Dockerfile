# Utilisation d'une image Python 3.9 légère
FROM python:3.9-slim

# Définition du répertoire de travail
WORKDIR /app

# Copier le fichier des dépendances et les installer
# Créez un fichier requirements.txt dans votre projet avec la liste des dépendances (dash, plotly, pandas, etc.)
COPY requirements.txt .
RUN mkdir -p /app/data/currencies /app/data/analysis
RUN pip install --no-cache-dir -r requirements.txt

# Copier l'ensemble du code de l'application dans le container
COPY . .

# Exposer le port utilisé par Dash
EXPOSE 8050

# Commande de démarrage de l'application
CMD ["python", "main.py"]