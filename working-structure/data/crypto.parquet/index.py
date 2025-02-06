import pandas as pd

df = pd.read_parquet("./part-00001-5851f200-83cc-499c-b073-b049690dcd47-c000.snappy.parquet")

# Afficher les 5 premiers lignes
print(df.head())