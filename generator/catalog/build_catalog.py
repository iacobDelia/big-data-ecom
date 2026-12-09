import json
from pathlib import Path

import pandas as pd

HERE = Path(__file__).parent
SOURCE = HERE / "source"
OUT = HERE

COLUMNS = ["event_type", "product_id", "category_code", "brand", "price"]
EVENTS = ["view", "cart", "purchase"]

# cum combinam randurile unui produs: primul text gasit, ultimul pret, suma evenimentelor
AGG = {"category_code": "first", "brand": "first", "price": "last", **{e: "sum" for e in EVENTS}}

# aduaga coloanele view cart si purchase la df-ul existent
# si dupa le numara pentru fiecare produs
def aggregate(df):
    # cate o coloana true/false pe tip de eveniment, ca sa le putem numara cu sum
    for e in EVENTS:
        df[e] = df["event_type"] == e
    return df.groupby("product_id").agg(AGG)


def read_parts():
    # fisierele sunt prea mari pentru memorie, asa ca le citim pe bucati
    # si pastram doar totalurile pe produs din fiecare bucata
    parts = []
    for path in sorted(SOURCE.glob("*.csv")):
        for i, chunk in enumerate(pd.read_csv(path, usecols=COLUMNS, chunksize=5_000_000)):
            parts.append(aggregate(chunk))
            print(f"{path.name}: {(i + 1) * 5}M randuri")
    return parts


def build_catalog(parts):
    # un produs apare in mai multe bucati, deci mai combinam o data
    # index 0 = product_id
    catalog = pd.concat(parts).groupby(level=0).agg(AGG)
    # produsele fara view-uri nu pot fi alese de generator
    catalog = catalog[catalog["view"] > 0]
    return catalog.sort_values("view", ascending=False).reset_index()


def compute_rates(catalog):
    return {
        "cart_rate": float(catalog["cart"].sum() / catalog["view"].sum()),
        "purchase_rate": float(catalog["purchase"].sum() / catalog["cart"].sum()),
    }


def main():
    catalog = build_catalog(read_parts())
    rates = compute_rates(catalog)

    catalog.to_parquet(OUT / "catalog.parquet", index=False)
    (OUT / "rates.json").write_text(json.dumps(rates, indent=2))
    print(f"{len(catalog)} produse, {rates}")


if __name__ == "__main__":
    main()
