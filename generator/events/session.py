import random
import uuid
from datetime import datetime, timezone

import pandas as pd

END_PROB = 0.15
SAME_CATEGORY_PROB = 0.5
NUM_USERS = 10_000


class Catalog:
    def __init__(self, path):
        df = pd.read_parquet(path)
        # nan -> None, ca sa iasa null in json
        # unele produse nu au category_code sau brand
        df = df.astype(object).where(df.notna(), None)
        self.products = df.to_dict("records")
        # cum_weights face alegerea ponderata rapida (cautare binara)
        self.cum_weights = df["view"].cumsum().tolist()
        self.by_category = {}
        # cat -> categoria
        # group -> df cu aceleasi coloane ca df original, dar sunt doar randurile pt categoria aceea
        for cat, group in df.groupby("category_code"):
            # dictionar: categorie: (dictionar din df, lista cu sumele acumulate)
            self.by_category[cat] = (group.to_dict("records"), group["view"].cumsum().tolist())

    # returneaza un produs random in functie de cate viewuri are
    def popular(self):
        return random.choices(self.products, cum_weights=self.cum_weights)[0]

    def similar(self, product):
        if product["category_code"] not in self.by_category:
            return self.popular()
        products, cum_weights = self.by_category[product["category_code"]]
        return random.choices(products, cum_weights=cum_weights)[0]


def session(catalog, rates):
    # o sesiune e un generator: fiecare next() da urmatorul eveniment
    user_id = random.randint(1, NUM_USERS)
    session_id = str(uuid.uuid4())
    cart = []

    def event(event_type, product):
        return {
            "event_time": datetime.now(timezone.utc).isoformat(timespec="milliseconds"),
            "event_type": event_type,
            "product_id": product["product_id"],
            "category_code": product["category_code"],
            "brand": product["brand"],
            "price": product["price"],
            "user_id": user_id,
            "user_session": session_id,
        }

    product = catalog.popular()

    # partea in care userul se uita prin magazin
    while True:
        # se uita prin magazin
        yield event("view", product)
        # sansa sa puna produsul in cos
        if random.random() < rates["cart_rate"]:
            cart.append(product)
            yield event("cart", product)
        # sansa ca userul sa plece
        if random.random() < END_PROB:
            break
        # sansa ca urmatorul produs la care se uita sa fie din aceeasi categorie
        if random.random() < SAME_CATEGORY_PROB:
            product = catalog.similar(product)
        # altfel se uita la un produs oarecare ales dupa popularitate
        else:
            product = catalog.popular()
    # sansa sa cumpere ce are in cos
    for product in cart:
        if random.random() < rates["purchase_rate"]:
            yield event("purchase", product)
