
import requests

countries = ["MAR", "TUN", "DZA", "EGY", "FRA"]

indicators = {
    "NY.GDP.MKTP.CD": "GDP (current US$)",
    "FP.CPI.TOTL.ZG": "Inflation",
    "SP.POP.TOTL": "Population",
    "SL.UEM.TOTL.ZS": "Unemployment",
    "SP.DYN.LE00.IN": "Life expectancy"
}

all_data = []

for country in countries:
    for indicator_code, indicator_label in indicators.items():

        url = f"https://api.worldbank.org/v2/country/{country}/indicator/{indicator_code}"

        params = {
            "format": "json",
            "per_page": 1000
        }

        response = requests.get(url, params=params, timeout=30)
        response.raise_for_status()

        data = response.json()

        if not isinstance(data, list) or len(data) < 2 or not isinstance(data[1], list):
            raise ValueError(f"Invalid API response for {country} - {indicator_code}: {data}")

        observations = data[1]

        for obs in observations:
            if obs["value"] is not None:
                all_data.append({
                    "country_code": obs["countryiso3code"],
                    "country_name": obs["country"]["value"],
                    "indicator_code": indicator_code,
                    "indicator_label": indicator_label,
                    "year": int(obs["date"]),
                    "value": float(obs["value"])
                })

        print(f"Finished: {country} - {indicator_code}")

print("\nTotal observations extracted:", len(all_data))

print("\nFirst 5 records:")
for row in all_data[:5]:
    print(row)


import pandas as pd

df = pd.DataFrame(all_data)

df.to_csv("indicators.csv", index=False)

print("\nCSV successfully created!")
print("Number of rows:", len(df))
print(df.head())
