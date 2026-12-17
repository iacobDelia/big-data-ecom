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

### Ce contine data/clean

Fiecare rand e un eveniment (`view`, `cart` sau `purchase`). Acelasi produs apare in mai multe randuri, cate unul pentru fiecare actiune a unui user. In catalog, fiecare produs apare o singura data. Evenimentele duplicate au fost eliminate.

## Analiza Data Science

Toate metodele specifice data science au fost implemnetate in `analytics/analyze.py`.

Scriptul ruleaza intr-o bucla la fiecare 2 minute. Intervalul de 2 minute e ales pentru ca Spark scrie date noi in `data/clean/` o data pe minut (deci mai des nu ar aparea nimic nou), iar o runda de analiza dureaza 40-60 de secunde (vezi loguri). Intervalul se poate schimba din `.env`, cu `ANALYTICS_INTERVAL_SECONDS`.

Cum functioneaza:
1. citim toate evenimentele din `data/clean/`
2. calculam cele 11 rezultate
3. scriem in `data/results/`, peste cele vechi
4. asteptam 2 minute si o ia de la capat

La fiecare runda, analiza se reface de la zero pe toate datele adunate pana atunci
(nu se calculeaza doar evenimentele noi). Am ales asta din doua motive:

- e simplu si rezultatele sunt mereu corecte, inclusiv pentru evenimentele care
  ajung mai tarziu in `data/clean/`
- modelele de machine learning (ALS si KMeans) trebuie antrenate oricum pe toate
  datele, nu doar pe cele noi

Containerul `analytics` foloseste aceeasi imagine de Spark ca serviciul `spark`, plus
`numpy` (instalat in `analytics/Dockerfile`), de care are nevoie partea de machine
learning din Spark.

Fiecare rezultat e salvat intai intr-un folder temporar si apoi mutat peste cel vechi,
ca vizualizarea sa nu citeasca niciodata un rezultat scris pe jumatate.

### Rezultate

Fiecare rezultat e un folder in `data/results/`, cu un singur fisier parquet.
Se citeste cu pandas: `pd.read_parquet("data/results/funnel")`.

### Pe scurt (TL;DR)

Analiza ia toate click-urile curatate din `data/clean/` si raspunde la 4 intrebari.
Raspunsurile ajung in `data/results/` si se recalculeaza singure la fiecare 2 minute.

| Intrebare | Rezultate | Exemplu |
|---|---|---|
| Cat vindem? | `funnel` | din 100 de view-uri, ~4 ajung in cos; din 100 de cosuri, ~42 sunt cumparate |
| Ce se vinde si cand? | `top_products`, `top_categories`, `top_brands`, `activity_per_minute`, `session_stats` | telefoanele aduc cei mai multi bani; o vizita are ~7 click-uri |
| Ce sa recomandam? | `also_viewed`, `user_recommendations` | cine s-a uitat la Samsung s-a uitat si la iPhone; 10 produse pentru fiecare user |
| Ce fel de clienti avem? | `user_segments`, `segment_summary`, `kmeans_silhouette` | 3 tipuri: "doar se uita", "abandoneaza cosul", "cumparatori" |

Primele doua intrebari sunt de numarare (grupam randurile si numaram).
Ultimele doua folosesc machine learning din Spark MLlib: **ALS** pentru recomandari
si **KMeans** pentru tipurile de clienti.

### Formule

**Funnel si topuri** (aceleasi formule, pe total sau pe fiecare produs / categorie / brand):
```
cart_rate     = carts / views * 100            (cat % din view-uri ajung in cos)
purchase_rate = purchases / carts * 100        (cat % din cos e cumparat)
revenue       = suma pretului, doar la evenimentele purchase
```

**Sesiuni** (intai o linie pentru fiecare sesiune, apoi media pe toate):
```
durata sesiunii   = ora ultimului click - ora primului click
conversion_rate   = sesiuni cu cel putin o cumparare / toate sesiunile * 100
avg_order_value   = bani cheltuiti in total / sesiuni cu cel putin o cumparare
```

**also_viewed:**
```
sessions_together(A, B) = in cate sesiuni s-au vazut si produsul A, si produsul B
```
Pentru fiecare produs A pastram cele 5 produse B cu cel mai mare `sessions_together`.

**ALS (recomandari):**
```
scor(user, produs) = 1 * nr. view-uri + 3 * nr. cart-uri + 5 * nr. cumparari
```
ALS da fiecarui user si fiecarui produs cate 10 numere ("gusturi"). Le alege astfel incat
pentru perechile cunoscute sa iasa cat mai aproape de scorul de mai sus. Pentru perechile
necunoscute, scorul estimat se calculeaza din aceste numere, iar userului i se recomanda
produsele cu scorul estimat cel mai mare.

**KMeans (tipuri de clienti):**
```
valori pentru fiecare user: views, carts, purchases, bani cheltuiti
pregatire:  x' = (log(1 + x) - media) / deviatia standard
```
KMeans pune 3 "centre", trimite fiecare user la cel mai apropiat centru, muta fiecare
centru in mijlocul userilor lui si repeta pana nu se mai misca nimic.

**Silhouette (de ce 3 grupuri):**
```
s = (b - a) / max(a, b)
a = distanta medie de la un user la ceilalti din grupul lui
b = distanta medie de la un user la cei din cel mai apropiat alt grup
```
`s` e intre -1 si 1. Aproape de 1 = userul e clar in grupul bun. Scorul final e media pe toti userii.

#### Statistici (detaliat)

| Rezultat | Ce arata |
|---|---|
| `funnel` | cate view-uri, cart-uri si cumparari au fost in total, venitul total, cat la suta din view-uri ajung in cos (`cart_rate`) si cat la suta din cos ajunge cumparat (`purchase_rate`). `computed_at` = cand a fost calculat |
| `top_products` | cele mai cumparate 50 de produse |
| `top_categories` | cele 50 de categorii care au adus cei mai multi bani (categoria lipsa apare ca `necunoscut`) |
| `top_brands` | cele 50 de branduri care au adus cei mai multi bani |
| `activity_per_minute` | cate view-uri, cart-uri si cumparari au fost in fiecare minut |
| `session_stats` | cum arata o vizita tipica: numarul de sesiuni, cate evenimente si view-uri are in medie o sesiune, cat dureaza, cat la suta din sesiuni se termina cu o cumparare si cat cheltuie in medie un client |

Procentele din `funnel` ies apropiate de cele din `generator/catalog/rates.json`
(~3.8% si ~42%). Generatorul foloseste aceste procente ca sa decida ce face fiecare
user, deci daca analiza le regaseste la capatul pipeline-ului, inseamna ca datele au
trecut prin Kafka si prin curatare fara sa se piarda sau sa se dubleze.

Observatie: la topuri, `cart_rate` e ~3.8% la toate produsele si categoriile, pentru
ca generatorul da aceeasi sansa de "pune in cos" tuturor produselor. In datele reale
ar exista diferente intre categorii.

#### Recomandari

| Rezultat | Ce arata |
|---|---|
| `also_viewed` | pentru fiecare produs, top 5 produse vazute in aceleasi sesiuni ("cine a vazut X a vazut si Y") |
| `user_recommendations` | 10 produse recomandate fiecarui user, calculate cu ALS |

`also_viewed` numara de cate ori apar doua produse in aceeasi sesiune. Cu cat apar
impreuna mai des, cu atat sunt mai "inrudite".

`user_recommendations` foloseste ALS (Alternating Least Squares) din Spark MLlib:

1. pentru fiecare user si produs se calculeaza un scor din ce a facut userul:
   view = 1 punct, cart = 3 puncte, purchase = 5 puncte
2. ALS invata din toti userii ce produse "merg impreuna" si estimeaza un scor si
   pentru produsele cu care userul nu a interactionat inca
3. pentru fiecare user se pastreaza cele 10 produse cu cel mai mare scor estimat,
   fara cele pe care le-a vazut deja

Limitare: generatorul alege la intamplare un user pentru fiecare sesiune, deci userii
simulati nu au gusturi reale, iar recomandarile ies in mare parte produsele populare.
Pe datele reale de pe Kaggle, ALS ar gasi tipare reale.

#### Tipuri de clienti (segmentare)

| Rezultat | Ce arata |
|---|---|
| `user_segments` | fiecare user, cu grupul din care face parte |
| `segment_summary` | pentru fiecare grup: cati useri are si cum se comporta in medie |
| `kmeans_silhouette` | cat de bine se separa grupurile pentru 2, 3, 4, 5 si 6 grupuri |

Segmentarea foloseste KMeans din Spark MLlib:

1. pentru fiecare user se calculeaza 4 valori: cate view-uri, cart-uri si cumparari
   a avut si cati bani a cheltuit
2. valorile sunt trecute prin `log(1 + x)` (ca userii cu valori foarte mari sa nu
   "traga" grupurile dupa ei) si aduse la aceeasi scara cu `StandardScaler`
   (altfel banii cheltuiti, care sunt in sute, ar conta mai mult decat numarul de
   cumparari, care e intre 0 si 5)
3. KMeans imparte userii in 3 grupuri de useri care se comporta asemanator

KMeans numeroteaza grupurile 0, 1, 2. Numele le-am dat noi, dupa cum se comporta
userii din fiecare grup:

| Grup | Ce fac |
|---|---|
| `doar se uita` | se uita la produse, aproape nu pun nimic in cos |
| `abandoneaza cosul` | pun produse in cos, dar nu cumpara |
| `cumparatori` | cumpara |

Numarul de grupuri (3) e ales cu ajutorul scorului silhouette (intre -1 si 1, mai mare =
grupuri mai bine separate). Cu 3 grupuri scorul e bun si grupurile se pot explica usor.
Cu 2 grupuri scorul e mai mare, dar grupurile ar fi doar "cumpara / nu cumpara".
Numarul de grupuri se poate schimba din `KMEANS_K`.

Pretul mediu al produselor vazute nu e folosit la grupare, pentru ca ar imparti userii
dupa ce produse s-au nimerit sa vada, nu dupa cum se comporta. Apare doar ca
informatie in `segment_summary`.

### Verificare

`spark/check.py` verifica atat `data/clean/`, cat si `data/results/`:

```bash
docker compose run --rm -T spark /opt/spark/bin/spark-submit /app/check.py 2>/dev/null
```

Pentru `data/results/` ruleaza 32 de verificari (de exemplu: exista toate rezultatele,
procentele din funnel sunt apropiate de `rates.json`, rezultatele au fost calculate in
ultimele 5 minute, niciun user nu primeste mai mult de 10 recomandari) si afiseaza la
final cate au trecut si cate au picat. Imediat dupa pornire, cand sunt putine date,
procentele pot iesi putin in afara marjei; dupa cateva minute se stabilizeaza.

Log-urile analizei: `docker compose logs -f analytics`

## Pasii urmatori

[x] Analiza data science pe datele din `data/clean/` (de exemplu recomandari de produse si topuri). Rezultatele se scriu in `data/results/`, in format parquet.

[] Vizualizare analiza data science pe baza rezultatelor din `/data/results/` cu streamlit (?)
