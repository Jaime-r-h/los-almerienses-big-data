import boto3 # Para conectar con AWS
from TradingviewData import TradingViewData, Interval # Para obtener los datos históricos con TradingView
import pandas as pd

request = TradingViewData() # Hacemos la request

nifty_data = request.get_hist(symbol='LINKUSD',exchange='BINANCE',interval=Interval.daily,n_bars=1484) # Pedimos los datos de
# 1484 días (años de 2022 a 2025) de Chainlink, en el exchange BINANCE

print(nifty_data)

nifty_data.index = pd.to_datetime(nifty_data.index) # Convertimos el índice a datetime para filtrar por año

data_2022 = nifty_data[nifty_data.index.year == 2022] # Filtramos por año
data_2023 = nifty_data[nifty_data.index.year == 2023]
data_2024 = nifty_data[nifty_data.index.year == 2024]
data_2025 = nifty_data[nifty_data.index.year == 2025]


data_2022.to_csv("linkusd2022.csv", index = False) # Guardamos los CSV
data_2023.to_csv("linkusd2023.csv", index = False)
data_2024.to_csv("linkusd2024.csv", index = False)
data_2025.to_csv("linkusd2025.csv", index = False)

session = boto3.Session(profile_name='Comillas-BIGDATA-Alumnos-390844760833') # Nos conectamos al perfil de AWS
s3 = session.client('s3') # Nos conectamos a S3

bucket_name = "linkusd-bucket" # Nombre del bucket

s3.put_object(Bucket = bucket_name, Key = "year=2022/") # Creamos objetos vacíos para meter los CSV
s3.put_object(Bucket = bucket_name, Key = "year=2023/")
s3.put_object(Bucket = bucket_name, Key = "year=2024/")
s3.put_object(Bucket = bucket_name, Key = "year=2025/")

s3.upload_file("linkusd2022.csv",bucket_name, "year=2022/linkusd2022.csv") # Metemos los CSV
s3.upload_file("linkusd2023.csv",bucket_name, "year=2023/linkusd2023.csv")
s3.upload_file("linkusd2024.csv",bucket_name, "year=2024/linkusd2024.csv")
s3.upload_file("linkusd2025.csv",bucket_name, "year=2025/linkusd2025.csv")