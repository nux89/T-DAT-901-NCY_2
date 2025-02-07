import os
import glob
import pandas as pd
import dash
from dash import dcc, html, Input, Output, State
import plotly.graph_objects as go
import pyarrow.dataset as ds
import dash_bootstrap_components as dbc
from functools import lru_cache
from datetime import datetime, timedelta
import numpy as np

# Utilisation du thème DARKLY pour un dashboard en dark
external_stylesheets = [dbc.themes.DARKLY]

# Optimisation du cache avec une durée de validité
class TimedCache:
    def __init__(self, seconds: int = 300):
        self.cache = {}
        self.timeout = seconds

    def get_or_set(self, key, callback):
        now = datetime.now()
        if key in self.cache:
            result, timestamp = self.cache[key]
            if (now - timestamp).seconds < self.timeout:
                return result
        result = callback()
        self.cache[key] = (result, now)
        return result

# Instance globale du cache
data_cache = TimedCache(seconds=300)

# Remplacement de la fonction load_parquet_data avec cache et pyarrow.dataset
@lru_cache(maxsize=32)
def load_parquet_data(directory_path):
    """
    Charge récursivement tous les fichiers Parquet d'un dossier partitionné
    en utilisant pyarrow.dataset pour récupérer également les colonnes de partition.
    """
    print(f"[LOG] Début du chargement des données depuis: {directory_path}")
    try:
        dataset = ds.dataset(directory_path, format="parquet", partitioning="hive", use_legacy_dataset=False)
        table = dataset.to_table()
        df = table.to_pandas()
        print(f"[LOG] Chargement terminé: {len(df)} lignes chargées depuis {directory_path}")
        return df
    except Exception as e:
        print(f"[ERROR] Erreur lors du chargement du dataset depuis {directory_path}: {str(e)}")
        return pd.DataFrame()

def load_partitioned_data(base_path, timeframe, symbol=None, start_date=None, end_date=None):
    """Charge les données en respectant la structure des partitions"""
    try:
        print(f"[LOG] Début du chargement des données partitionnées depuis: {base_path}")
        filters = []
        if symbol:
            filters.append(('symbol', '=', symbol))
        if start_date:
            # Ajout des filtres de date basés sur les partitions
            start_dt = pd.to_datetime(start_date)
            filters.extend([
                ('year', '>=', start_dt.year),
                ('month', '>=', start_dt.month),
                ('day', '>=', start_dt.day)
            ])
        
        dataset = ds.dataset(
            base_path,
            format="parquet",
            partitioning="hive",
            filters=filters
        )
        
        df = dataset.to_table().to_pandas()
        print(f"[LOG] Chargement des données partitionnées terminé: {len(df)} lignes chargées.")
        return df
    except Exception as e:
        print(f"[ERROR] Erreur lors du chargement des données partitionnées depuis {base_path}: {str(e)}")
        return pd.DataFrame()

# Chemins d'accès aux données modifiés pour correspondre aux montages dans le container
CURRENCIES_DIR = '/app/data/currencies'
ANALYSIS_DIR_BASE = '/app/data/analysis'

# Initialisation de l'app Dash avec bootstrap theme
app = dash.Dash(__name__, suppress_callback_exceptions=True, external_stylesheets=external_stylesheets)
app.title = "Crypto Dashboard"

# Mise à jour du layout avec plus d'options
app.layout = html.Div([
    dbc.NavbarSimple(
        brand="Crypto Dashboard",
        brand_href="#",
        color="dark",
        dark=True,
        fluid=True
    ),
    dbc.Container([
        dbc.Row([
            dbc.Col([
                dbc.Card([
                    dbc.CardHeader("Filtres"),
                    dbc.CardBody([
                        dbc.Row([
                            dbc.Col([
                                html.Label("Symbole:"),
                                dcc.Dropdown(id='symbol-dropdown')
                            ], width=3),
                            dbc.Col([
                                html.Label("Timeframe:"),
                                dcc.Dropdown(
                                    id='timeframe-dropdown',
                                    options=[
                                        {'label': '5 Minutes', 'value': '5m'},
                                        {'label': '30 Minutes', 'value': '30m'},
                                        {'label': '1 Heure', 'value': '1h'},
                                        {'label': '4 Heures', 'value': '4h'},
                                        {'label': '1 Jour', 'value': '1d'}
                                    ],
                                    value='1h'
                                )
                            ], width=3),
                            dbc.Col([
                                html.Label("Période:"),
                                dcc.DatePickerRange(
                                    id='date-range',
                                    start_date=datetime.now() - timedelta(days=7),
                                    end_date=datetime.now()
                                )
                            ], width=6)
                        ]),
                        dbc.Row([
                            dbc.Col([
                                html.Label("Indicateurs:"),
                                dcc.Checklist(
                                    id='indicators-checklist',
                                    options=[
                                        {'label': 'SMA', 'value': 'sma'},
                                        {'label': 'EMA', 'value': 'ema'},
                                        {'label': 'MACD', 'value': 'macd'},
                                        {'label': 'RSI', 'value': 'rsi'},
                                        {'label': 'Bollinger Bands', 'value': 'bb'}
                                    ],
                                    value=['sma', 'ema'],
                                    inline=True
                                )
                            ])
                        ], className="mt-3")
                    ])
                ])
            ])
        ]),
        dbc.Row([
            dbc.Col([
                dbc.Card([
                    dbc.CardHeader("Graphique Principal"),
                    dbc.CardBody([
                        dcc.Loading(
                            id="loading-main-graph",
                            children=dcc.Graph(id='main-graph')
                        )
                    ])
                ])
            ])
        ], className="mt-3"),
        dbc.Row([
            dbc.Col([
                dbc.Card([
                    dbc.CardHeader("Indicateurs Techniques"),
                    dbc.CardBody([
                        dcc.Loading(
                            id="loading-indicators",
                            children=dcc.Graph(id='indicators-graph')
                        )
                    ])
                ])
            ])
        ], className="mt-3")
    ], fluid=True)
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
    if df_tech.empty:
        return [], None
    # Vérifier si la colonne 'symbol' existe, sinon essayer 'instid'
    col_name = 'symbol' if 'symbol' in df_tech.columns else ('instid' if 'instid' in df_tech.columns else None)
    if not col_name:
        print("[LOG] Aucune colonne de symbole détectée dans les données techniques.")
        return [], None
    symbols = sorted(df_tech[col_name].unique())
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
    print("[LOG] Exécution du callback update_raw_symbols")
    df_raw = load_parquet_data(CURRENCIES_DIR)
    if df_raw.empty:
        print("[LOG] Aucun donnée chargée pour raw data.")
        return [], None
    if 'instId' not in df_raw.columns:
        df_raw = df_raw.reset_index()
    if 'instId' not in df_raw.columns:
        print("[LOG] La colonne 'instId' est introuvable après reset_index()")
        return [], None
    symbols = sorted(df_raw['instId'].unique())
    print(f"[LOG] Symboles détectés: {symbols}")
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

@app.callback(
    [Output('main-graph', 'figure'),
     Output('indicators-graph', 'figure')],
    [Input('symbol-dropdown', 'value'),
     Input('timeframe-dropdown', 'value'),
     Input('date-range', 'start_date'),
     Input('date-range', 'end_date'),
     Input('indicators-checklist', 'value')]
)
def update_graphs(symbol, timeframe, start_date, end_date, indicators):
    print("[LOG] Exécution du callback update_graphs")
    print(f"[LOG] symbol: {symbol}, timeframe: {timeframe}, start_date: {start_date}, end_date: {end_date}, indicators: {indicators}")
    if not all([symbol, timeframe, start_date, end_date]):
        print("[WARNING] Paramètres manquants, retour d'un graphique vide.")
        return go.Figure(), go.Figure()

    # Chargement des données avec cache
    def load_data():
        print("[LOG] Chargement des données...")
        try:
            candles = load_partitioned_data(
                f"{ANALYSIS_DIR_BASE}/candles_{timeframe}",
                timeframe, symbol, start_date, end_date
            )
            technical = load_partitioned_data(
                f"{ANALYSIS_DIR_BASE}/technical_{timeframe}",
                timeframe, symbol, start_date, end_date
            )
            print("[LOG] Chargement des données terminé.")
            return candles, technical
        except Exception as e:
            print(f"[ERROR] Erreur lors du chargement des données: {str(e)}")
            return pd.DataFrame(), pd.DataFrame()

    candles_df, technical_df = data_cache.get_or_set(
        f"{symbol}_{timeframe}_{start_date}_{end_date}",
        load_data
    )

    if candles_df.empty or technical_df.empty:
        print("[WARNING] Aucun donnée chargée, retour d'un graphique vide.")
        return go.Figure(), go.Figure()

    # Création du graphique principal
    main_fig = go.Figure()
    try:
        main_fig.add_trace(go.Candlestick(
            x=candles_df['timestamp'],
            open=candles_df['open'],
            high=candles_df['high'],
            low=candles_df['low'],
            close=candles_df['close'],
            name='Prix'
        ))
    except Exception as e:
        print(f"[ERROR] Erreur lors de la création du graphique principal: {str(e)}")

    # Ajout des indicateurs sélectionnés
    if 'sma' in indicators:
        try:
            for period in [7, 25, 99]:
                main_fig.add_trace(go.Scatter(
                    x=technical_df['timestamp'],
                    y=technical_df[f'sma_{period}'],
                    name=f'SMA {period}',
                    line=dict(width=1)
                ))
        except Exception as e:
            print(f"[ERROR] Erreur lors de l'ajout des indicateurs SMA: {str(e)}")

    # Création du graphique des indicateurs
    indicators_fig = go.Figure()
    
    if 'macd' in indicators:
        try:
            indicators_fig.add_trace(go.Scatter(
                x=technical_df['timestamp'],
                y=technical_df['macd'],
                name='MACD'
            ))
            indicators_fig.add_trace(go.Scatter(
                x=technical_df['timestamp'],
                y=technical_df['macd_signal'],
                name='Signal'
            ))
        except Exception as e:
            print(f"[ERROR] Erreur lors de l'ajout des indicateurs MACD: {str(e)}")

    if 'rsi' in indicators:
        try:
            indicators_fig.add_trace(go.Scatter(
                x=technical_df['timestamp'],
                y=technical_df['rsi'],
                name='RSI',
                yaxis='y2'
            ))
        except Exception as e:
            print(f"[ERROR] Erreur lors de l'ajout des indicateurs RSI: {str(e)}")

    # Mise à jour des layouts
    main_fig.update_layout(
        title=f"{symbol} - {timeframe}",
        xaxis_title="Temps",
        yaxis_title="Prix",
        xaxis_rangeslider_visible=False,
        height=600
    )

    indicators_fig.update_layout(
        title="Indicateurs Techniques",
        xaxis_title="Temps",
        yaxis_title="Valeur",
        height=400,
        yaxis2=dict(
            title="RSI",
            overlaying="y",
            side="right",
            range=[0, 100]
        )
    )

    return main_fig, indicators_fig

# Lancement du serveur Dash
if __name__ == '__main__':
    # Lancer sur 0.0.0.0 pour être accessible de l'extérieur du container
    app.run_server(host='0.0.0.0', port=8050, debug=True)