# Schema datelor
## Sursa
https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store

## Construirea catalogului

Datasetul are ~14 GB, asa ca folosim scriptul `generator/catalog/build_catalog.py` pentru a-l reduce la un catalog mic de produse, pe care il foloseste generatorul.
Scriptul acesta e rulat o singura data pentru a crea `generator/catalog/catalog.parquet` si `generator/catalog/rates.json`. Astea sunt mici asa ca le-am pus direct pe github.

1. CSV-urile din `generator/catalog/source/` sunt citite pe bucati de cate 5 milioane de randuri, pentru ca nu incap in memorie sa le citim de-odata
2. Din fiecare bucata se numara, pentru fiecare produs, cate `view`, `cart` si `purchase` a avut
3. La final se aduna totalurile din toate bucatile, ca un produs sa apara o singura data
4. Se pastreaza doar produsele cu cel putin un `view`, sortate dupa popularitate
5. Se calculeaza doua rate: cat la suta din viewuri ajung in cos si cat la suta din cos ajunge la cumparare

Rezultatul e salvat in `generator/catalog/`:
- `catalog.parquet` (~2.5 MB, ~207k produse): `product_id`, `category_code`, `brand`, `price`, `view`, `cart`, `purchase`
- `rates.json`: `cart_rate` (~3.8%) si `purchase_rate` (~42%)

## Schema evenimentelor din Kafka

Topicul e `ecommerce-events`, avem 1 broker si 3 partitii pe care spark poate sa le citeasca in paralel. cheia mesajului e `user_session`

Evenimentele aceleiasi sesiuni au aceeasi cheie, deci vor ajunge in aceeasi partitie (pt ca kafka calculeaza un hash pe cheie si face hash(id) % 3 deci e tot timpul acelasi rezultat)

### campuri

aceleasi coloane ca in datasetul de pe kaggle, fara category_id

| Camp | Tip | Nullable? | Descriere |
|---|---|---|---|
| `event_time` | string | nu | ora evenimentului, ISO 8601 in UTC, cu milisecunde |
| `event_type` | string | nu | `view`, `cart` sau `purchase` |
| `product_id` | number (intreg) | nu | id-ul produsului |
| `category_code` | string | da | ex. `electronics.smartphone` |
| `brand` | string | da | ex. `samsung` |
| `price` | number | nu | pretul produsului |
| `user_id` | number (intreg) | nu | id-ul userului (1–10000) |
| `user_session` | string | nu | UUID unic pe sesiune |

### Exemplu

```json
{
  "event_time": "2026-12-07T20:15:03.123+00:00",
  "event_type": "view",
  "product_id": 1004856,
  "category_code": "electronics.smartphone",
  "brand": "samsung",
  "price": 130.76,
  "user_id": 512,
  "user_session": "3f2b8c1e-6a4d-4c1b-9e7a-2d5f8b0c4a91"
}
```

### Cum arata o sesiune

1. Userul vede produse (`view`). Primul produs e ales dupa popularitate, urmatoarele sunt din aceeasi categorie sau din nou dupa popularitate.
2. Dupa fiecare `view`, produsul poate fi pus in cos (`cart`) imediat dupa view.
3. Cand sesiunea se termina, fiecare produs din cos poate fi cumparat (`purchase`).

Un user (`user_id`) poate avea mai multe sesiuni.

## Date murdare

Ca sa avem ce curata in Spark, generatorul strica intentionat o parte din evenimente. Cat de multe se seteaza din `DIRTY_RATE` (implicit `0.075`, adica ~7.5% din evenimente; `0` = doar date curate).

| Problema | Exemplu | Cat de des |
|---|---|---|
| mesaj duplicat | acelasi eveniment trimis de 2 ori, identic | ~2% |
| eveniment intarziat | `event_time` cu 1–10 minute in trecut | ~2% |
| `event_type` scris inconsistent | `"VIEW"`, `"Cart"`, `" purchase "` | ~1% |
| pret invalid | `-130.76`, `0` sau string `"130.76"` | ~1% |
| camp obligatoriu lipsa | lipseste `user_session` sau `product_id` | ~1% |
| JSON stricat | mesaj taiat la jumatate | ~0.5% |

Cheia mesajului e mereu `user_session`, chiar daca campul lipseste din JSON.

## Restul datelor
Propun ca dupa ce curatam datele in Pyspark sa le scriem in data/clean/, iar dupa ce facem ceva data science crazy sa le punem in data/results/, ambele in format parquet (data/ e deja adaugat in gitignore).

## Curatarea datelor (Spark)
 
`spark/clean.py` citeste evenimentele din Kafka cu Spark Structured Streaming si le scrie curate in `data/clean/`, in format parquet, partitionat pe zile (`event_date`). 
 
| Problema | Ce face `clean.py` |
|---|---|
| JSON stricat sau camp obligatoriu lipsa | arunca evenimentul |
| `event_type` scris inconsistent | il repara (litere mici, fara spatii) |
| pret trimis ca text | il converteste in numar |
| pret negativ sau 0 | arunca evenimentul |
| mesaj duplicat | pastreaza un singur exemplar |
| eveniment intarziat (1-10 minute) | il pastreaza (watermark de 15 minute) |
 
### Rulare
 
```bash
docker compose up -d --build

Vizualizare date: docker compose run --rm -T spark /opt/spark/bin/spark-submit /app/check.py 2>/dev/null
# oprire:
docker compose down -v
```
 
**Atentie:**
- Nu este nevoie de rulare, deoarece totul a fost deja scris in data/clean.

## Ce contine data/clean

Fiecare rand e un eveniment (`view`, `cart` sau `purchase`). Acelasi produs apare in mai multe randuri, cate unul pentru fiecare actiune a unui user. In catalog, fiecare produs apare o singura data. Evenimentele duplicate au fost eliminate.

## Pasii urmatori

Analiza data science pe datele din `data/clean/` (de exemplu recomandari de produse si topuri). Rezultatele se scriu in `data/results/`, in format parquet.
