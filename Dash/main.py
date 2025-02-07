import os
import glob
import pandas as pd
import dash
from dash import dcc, html, Input, Output
import plotly.graph_objects as go
import pyarrow.dataset as ds
import dash_bootstrap_components as dbc
from functools import lru_cache

# Utilisation du thème DARKLY pour un dashboard en dark
external_stylesheets = [dbc.themes.DARKLY]

# Remplacement de la fonction load_parquet_data avec cache et pyarrow.dataset
@lru_cache(maxsize=32)
def load_parquet_data(directory_path):
    """
    Charge récursivement tous les fichiers Parquet d'un dossier partitionné
    en utilisant pyarrow.dataset pour récupérer également les colonnes de partition.
    """
    try:
        dataset = ds.dataset(directory_path, format="parquet", partitioning="hive", use_legacy_dataset=False)
        table = dataset.to_table()
        return table.to_pandas()
    except Exception as e:
        print(f"Erreur lors du chargement du dataset partitionné: {str(e)}")
        return pd.DataFrame()

# Chemins d'accès aux données modifiés pour correspondre aux montages dans le container
CURRENCIES_DIR = '/app/data/currencies'
ANALYSIS_DIR_BASE = '/app/data/analysis'

# Initialisation de l'app Dash avec bootstrap theme
app = dash.Dash(__name__, suppress_callback_exceptions=True, external_stylesheets=external_stylesheets)
app.title = "Crypto Dashboard"

# Mise en page améliorée en réorganisant les filtres et graphiques dans des cartes (cards)
app.layout = html.Div([
    dbc.NavbarSimple(
        brand="Crypto Dashboard",
        brand_href="#",
        color="dark",
        dark=True,
        fluid=True
    ),
    dbc.Container([
        dcc.Tabs(id="tabs", value="technical", children=[
            dcc.Tab(label='Technical Metrics', value="technical", children=[
                dbc.Card([
                    dbc.CardHeader("Filtres"),
                    dbc.CardBody(
                        dbc.Row([
                            dbc.Col([
                                html.Label("Sélectionnez le symbole :"),
                                dcc.Dropdown(
                                    id='tech-symbol-dropdown',
                                    placeholder="Sélectionnez un symbole"
                                )
                            ], width=6),
                            dbc.Col([
                                html.Label("Sélectionnez le timeframe :"),
                                dcc.Dropdown(
                                    id='tech-timeframe-dropdown',
                                    options=[
                                        {'label': '5 Minutes', 'value': '5m'},
                                        {'label': '30 Minutes', 'value': '30m'},
                                        {'label': '1 Hour', 'value': '1h'},
                                        {'label': '4 Hours', 'value': '4h'},
                                        {'label': '1 Day', 'value': '1d'}
                                    ],
                                    value='1h',
                                    clearable=False
                                )
                            ], width=6)
                        ], className="mb-2")
                    )
                ], className="mb-4"),
                dbc.Card([
                    dbc.CardHeader("Graphique Technique"),
                    dbc.CardBody(
                        dcc.Loading(
                            id="loading-tech",
                            type="default",
                            children=dcc.Graph(id='tech-graph')
                        )
                    )
                ])
            ]),
            dcc.Tab(label='Raw Data', value="raw", children=[
                dbc.Card([
                    dbc.CardHeader("Sélection"),
                    dbc.CardBody(
                        dbc.Row([
                            dbc.Col([
                                html.Label("Sélectionnez le symbole :"),
                                dcc.Dropdown(
                                    id='raw-symbol-dropdown',
                                    placeholder="Sélectionnez un symbole"
                                )
                            ], width=6)
                        ], className="mb-2")
                    )
                ], className="mb-4"),
                dbc.Card([
                    dbc.CardHeader("Graphique des Données Brutes"),
                    dbc.CardBody(
                        dcc.Loading(
                            id="loading-raw",
                            type="default",
                            children=dcc.Graph(id='raw-graph')
                        )
                    )
                ])
            ])
        ])
    ], fluid=True, className="mt-4")
])

# Callback pour initialiser la liste des symboles dans l'onglet Technical Metrics
@app.callback(
    Output('tech-symbol-dropdown', 'options'),
    Output('tech-symbol-dropdown', 'value'),
    Input('tech-timeframe-dropdown', 'value')
)
def update_tech_symbols(timeframe):
    # Construire le chemin pour la partition technique en fonction du timeframe
    technical_dir = os.path.join(ANALYSIS_DIR_BASE, f"technical_{timeframe}")
    df_tech = load_parquet_data(technical_dir)
    if df_tech.empty or 'symbol' not in df_tech.columns:
        return [], None
    symbols = sorted(df_tech['symbol'].unique())
    options = [{'label': s, 'value': s} for s in symbols]
    return options, symbols[0] if symbols else None

# Callback pour mettre à jour le graphique des métriques techniques
@app.callback(
    Output('tech-graph', 'figure'),
    Input('tech-symbol-dropdown', 'value'),
    Input('tech-timeframe-dropdown', 'value')
)
def update_technical_graph(selected_symbol, timeframe):
    if not selected_symbol or not timeframe:
        return go.Figure()

    # Chargement des données techniques
    technical_dir = os.path.join(ANALYSIS_DIR_BASE, f"technical_{timeframe}")
    technical_df = load_parquet_data(technical_dir)
    
    # Chargement des données des bougies
    candles_dir = os.path.join(ANALYSIS_DIR_BASE, f"candles_{timeframe}")
    candles_df = load_parquet_data(candles_dir)
    
    if technical_df.empty or candles_df.empty:
        return go.Figure()
    
    # Filtrer et fusionner les données
    technical_symbol = technical_df[technical_df['symbol'] == selected_symbol].copy()
    candles_symbol = candles_df[candles_df['symbol'] == selected_symbol].copy()
    
    # Création du graphique
    fig = go.Figure()
    
    # Ajout des bougies
    fig.add_trace(go.Candlestick(
        x=candles_symbol['timestamp'],
        open=candles_symbol['open'],
        high=candles_symbol['high'],
        low=candles_symbol['low'],
        close=candles_symbol['close'],
        name='Prix'
    ))
    
    # Ajout des indicateurs techniques
    for indicator in ['sma_7', 'sma_25', 'sma_99', 'ema_9', 'ema_21']:
        if indicator in technical_symbol.columns:
            fig.add_trace(go.Scatter(
                x=technical_symbol['timestamp'],
                y=technical_symbol[indicator],
                mode='lines',
                name=indicator.upper(),
                line=dict(width=1)
            ))
    
    # Mise à jour de la mise en page
    fig.update_layout(
        title=f"Analyse Technique {selected_symbol} ({timeframe})",
        xaxis_title="Temps",
        yaxis_title="Prix",
        xaxis_rangeslider_visible=False
    )
    return fig

# Modification du callback pour récupérer la colonne 'instId' dans le raw data
@app.callback(
    Output('raw-symbol-dropdown', 'options'),
    Output('raw-symbol-dropdown', 'value'),
    Input('raw-symbol-dropdown', 'id')
)
def update_raw_symbols(_):
    df_raw = load_parquet_data(CURRENCIES_DIR)
    if df_raw.empty:
        return [], None
    # Si la colonne 'instId' n'existe pas, essayer de la récupérer depuis l'index
    if 'instId' not in df_raw.columns:
        df_raw = df_raw.reset_index()
    if 'instId' not in df_raw.columns:
        print("La colonne 'instId' est introuvable dans les données raw.")
        return [], None
    symbols = sorted(df_raw['instId'].unique())
    options = [{'label': s, 'value': s} for s in symbols]
    return options, symbols[0] if symbols else None

# Modification du callback pour le graphique raw
@app.callback(
    Output('raw-graph', 'figure'),
    Input('raw-symbol-dropdown', 'value')
)
def update_raw_graph(selected_symbol):
    if not selected_symbol:
        return go.Figure()
    df_raw = load_parquet_data(CURRENCIES_DIR)
    if df_raw.empty:
        return go.Figure()
    if 'instId' not in df_raw.columns:
        df_raw = df_raw.reset_index()
    # Filtrer et trier les données pour le symbole sélectionné
    df_symbol = df_raw[df_raw['instId'] == selected_symbol].copy()
    df_symbol = df_symbol.sort_values('ts')
    # Création du graphique
    fig = go.Figure()
    fig.add_trace(go.Scatter(
        x=df_symbol['ts'],
        y=df_symbol['last'],
        mode='lines',
        name='Dernier Prix'
    ))
    if 'vol24h' in df_symbol.columns:
        fig.add_trace(go.Bar(
            x=df_symbol['ts'],
            y=df_symbol['vol24h'],
            name='Volume 24h',
            yaxis='y2'
        ))
    fig.update_layout(
        title=f"Données Brutes {selected_symbol}",
        xaxis_title="Temps",
        yaxis_title="Prix",
        yaxis2=dict(
            title="Volume",
            overlaying="y",
            side="right"
        )
    )
    return fig

# Lancement du serveur Dash
if __name__ == '__main__':
    # Lancer sur 0.0.0.0 pour être accessible de l'extérieur du container
    app.run_server(host='0.0.0.0', port=8050, debug=True)