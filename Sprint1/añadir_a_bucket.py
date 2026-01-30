import boto3
from TradingviewData import TradingViewData,Interval
import pandas as pd

request = TradingViewData()

nifty_data = request.get_hist(symbol='LINKUSD',exchange='BINANCE',interval=Interval.daily,n_bars=1484)

print(nifty_data)

nifty_data.index = pd.to_datetime(nifty_data.index)

data_2022 = nifty_data[nifty_data.index.year == 2022]
data_2023 = nifty_data[nifty_data.index.year == 2023]
data_2024 = nifty_data[nifty_data.index.year == 2024]
data_2025 = nifty_data[nifty_data.index.year == 2025]



data_2022.to_csv("linkusd2022.csv", index = False)
data_2023.to_csv("linkusd2023.csv", index = False)
data_2024.to_csv("linkusd2024.csv", index = False)
data_2025.to_csv("linkusd2025.csv", index = False)

session = boto3.Session(profile_name='Comillas-BIGDATA-Alumnos-390844760833')
s3 = session.client('s3')

bucket_name = "linkusd-bucket"

s3.put_object(Bucket = bucket_name, Key = "year=2022/")
s3.put_object(Bucket = bucket_name, Key = "year=2023/")
s3.put_object(Bucket = bucket_name, Key = "year=2024/")
s3.put_object(Bucket = bucket_name, Key = "year=2024/")

s3.upload_file("linkusd2022.csv",bucket_name, "year=2022/linkusd2022.csv")
s3.upload_file("linkusd2023.csv",bucket_name, "year=2023/linkusd2023.csv")
s3.upload_file("linkusd2024.csv",bucket_name, "year=2024/linkusd2024.csv")
s3.upload_file("linkusd2025.csv",bucket_name, "year=2025/linkusd2025.csv")