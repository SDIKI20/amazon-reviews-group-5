# Amazon Review Sentiment — Group 5

Big Data project (Spark + ML), subject 5: **Amazon Review Sentiment**.
Data team of an online video-game shop: *"What do customers say about our games and consoles?"*
We answer with PySpark DataFrame queries over 4.6 million reviews.

## Part 1 — Project

### Team

| Member | Name | Student ID | GitHub | Tasks |
|---|---|---|---|---|
| A | SDIKI Smail | | [SDIKI20](https://github.com/SDIKI20) | 1–3 |
| B | Aber Abdelatif | | [aberabdelatif](https://github.com/aberabdelatif) | 4–5 |
| C | Salim Zaidi | | [zedsalim](https://github.com/zedsalim) | 6–7 |
| D | Baslimane Elhoussein | | [hoxine11](https://github.com/hoxine11) | 8 |
| E | Tellai El Amine | | [milaminlord](https://github.com/milaminlord) | 9 |

### Setup

- Java JDK **17** (not 21+), Python **3.11**
- `pip install -r requirements.txt`
- Download the data into `data/` (do **not** unzip, Spark reads `.gz` directly):

```bash
mkdir -p data && cd data
curl -O https://mcauleylab.ucsd.edu/public_datasets/data/amazon_2023/raw/review_categories/Video_Games.jsonl.gz
curl -O https://mcauleylab.ucsd.edu/public_datasets/data/amazon_2023/raw/meta_categories/meta_Video_Games.jsonl.gz
```

> The `datarepo.eng.ucsd.edu` links given in the subject currently return *404*; the
> `mcauleylab.ucsd.edu` mirror above serves the same files.

### Layout

```
README.md                    this file (project + report)
Amazon_Reviews_GroupX.ipynb  the notebook (all tasks)
requirements.txt             Python packages
subject_job.py               (Phase B)
output/                      charts, logs, screenshots
data/                        datasets + Parquet copy (never committed)
.gitignore
```

### Run

```bash
jupyter notebook Amazon_Reviews_GroupX.ipynb
```

Then *Kernel → Restart & Run All*. All paths are relative to the repository folder.

### Git workflow

One branch per task (e.g. `task6-task7-salim`), small commits, a Pull Request to `main`,
reviewed and merged by another member.

## Part 2 — Report

### Executive summary

Customers are mostly happy: 74.5% of the 4.6 M reviews give 4 or 5 stars and the average rating
stays around 4 stars every year since 1999. Most complaints target accessories and hardware
(headsets, controllers, gift codes) rather than games, and reviews that mention a *refund* are
negative 81% of the time. Review volume peaked in 2020 and has been going down since.

### Phase A findings

#### Tasks 1–3: Data Cleaning, Filtering, and Grouping (SDIKI Smail)

**Task 1: Loading and Cleaning**
- Loaded the Amazon Video Games reviews dataset using PySpark.
- Removed the `images` column and reviews with empty text.
- Created `date` and `year` from the timestamp.
- Saved the cleaned data as Parquet and read it back.
- Rows before cleaning: 4,624,615
- Rows after cleaning: 4,620,997
- Date range: 1998-11-17 to 2023-09-12

**Task 2: Filtering and Sorting**
- Selected the 10 reviews with the highest helpful votes.
- Calculated the count and percentage of verified purchases.
- Counted reviews containing "refund" and those rated 1 or 2 stars.

**Task 3: Grouping with groupBy**
- Calculated review counts and percentages by rating.
- Calculated average review text length by rating.
- Compared average ratings for verified and non-verified purchases.

#### Tasks 4–5: Joins and Spark SQL (Aber Abdelatif)

**Task 4: Joins** (`parent_asin`, `inner` and `left_anti`)

| Product | Reviews | Avg rating |
|---|---|---|
| amFilm Screen Protector for Nintendo Switch | 18,097 | 4.65 |
| BENGOO Stereo Pro Gaming Headset | 17,301 | 4.18 |
| DualShock 4 Wireless Controller (PS4) | 15,580 | 3.98 |
| Xbox Live Gold: 1 Month Membership | 13,323 | 4.28 |
| Grand Theft Auto V: Premium Edition (Xbox One) | 12,097 | 4.49 |

- Reviews whose product is missing from the metadata: **0**.
- Average rating by price: under \$20 → **4.08**, \$20–\$50 → **4.09**, over \$50 → **4.07**. Price has almost no effect.

**Task 5: Stores with the most dissatisfied customers** (Spark SQL, stores with ≥ 5,000 reviews)

| Store | Reviews | 1–2 star share |
|---|---|---|
| Roblox | 7,897 | 39.08% |
| Encore | 7,270 | 37.24% |
| Datel | 6,159 | 32.93% |
| ASTRO Gaming | 14,855 | 32.61% |
| Collective Minds | 5,453 | 31.49% |

#### Tasks 6–7: Charts and Window Functions (Salim Zaidi)

**Task 6: Reviews and average rating per year**

![Reviews per year](output/task6_reviews_per_year.png)

![Average rating per year](output/task6_rating_per_year.png)

Reviews grew slowly until 2012, more than doubled in 2013 and peaked at **521,375 in 2020**
(COVID lockdowns), then went down in 2021 and 2022. The 2023 bar is small because the data stops
in September 2023. The average rating stays between 3.8 and 4.2 stars every year (overall 4.05),
with a slow decline since 2019.

**Task 7: Window functions**

Top product of each year (`row_number()` over `Window.partitionBy("year")`):

| Year | #1 product | Reviews |
|---|---|---|
| 2018 | amFilm Screen Protector for Nintendo Switch | 4,385 |
| 2019 | amFilm Screen Protector for Nintendo Switch | 3,735 |
| 2020 | BENGOO Stereo Pro Gaming Headset | 4,346 |
| 2021 | BENGOO Stereo Pro Gaming Headset | 5,189 |
| 2022 | Meta Quest 2 VR headset | 3,763 |
| 2023 | PlayStation 5 Console | 1,237 |

Yearly growth (`F.lag("reviews")` over `Window.orderBy("year")`): +122.6% in 2013, +17.9% in 2019,
+16.6% in 2020, then −8.2% in 2021 and −17.0% in 2022. The −54.7% of 2023 only reflects a partial year.

### Phase B findings

#### Task 8: Performance Comparison — JSON.GZ vs Parquet (Baslimane Elhoussein, Salim Zaidi)

**Objective:**

Compare the execution performance of Task 3 using the original JSON.GZ dataset and the cleaned Parquet dataset.

**Methodology:**

- Load the original JSON.GZ dataset and apply the same cleaning operations as Task 1.
- Load the cleaned Parquet dataset.
- Execute the three Task 3 analyses on both datasets.
- Measure execution time using Python's `time.perf_counter()`.
- Compare the number of partitions using `df.rdd.getNumPartitions()`.

**Results:**

| Performance Metric | JSON.GZ | Parquet |
|---|---:|---:|
| Execution Time | 84.54 seconds | 2.03 seconds |
| Number of Partitions | 1 | 12 |
| Number of Reviews | 4,620,997 | 4,620,997 |

**Performance Improvement:**

Parquet is approximately **42 times faster** than JSON.GZ, reducing execution time by **97.6%**
(laptop with 12 cores, `local[*]`; on Google Colab with `local[2]` we measured 200.19 s vs 26.54 s).

**Conclusion:**

The results demonstrate that Parquet provides better performance than JSON.GZ for our analytical workload. Its columnar storage format and the availability of multiple partitions help improve Spark processing efficiency.

Both formats produced identical results for the three Task 3 analyses, confirming that the data cleaning and conversion process preserved the analytical results.

**local[1] vs local[*], 3 runs each** (Salim Zaidi)

Task 3 timed 3 times per setting; the timer stops after actions (`count`, `collect`). Results are saved in `output/task8_timings.csv`.

| Setting | Partitions | Run 1 | Run 2 | Run 3 | Average |
|---|---|---|---|---|---|
| local[1] .jsonl.gz | 1 | 84.83 s | 84.78 s | 84.64 s | **84.75 s** |
| local[*] .jsonl.gz | 1 | 84.90 s | 84.47 s | 84.04 s | **84.47 s** |
| local[1] Parquet copy | 9 | 7.34 s | 7.20 s | 7.17 s | **7.24 s** |
| local[*] Parquet copy | 12 | 1.77 s | 1.51 s | 1.46 s | **1.58 s** |

- A `.gz` file cannot be split: Spark reads it in **1 partition**, so more cores give **no gain** (84.8 s vs 84.5 s).
- Parquet is split into many partitions, so more cores make it about **4.6× faster** (7.2 s → 1.6 s).
- On all cores, Parquet is about **53× faster** than the original JSON.GZ file.
- **Conclusion:** convert to Parquet first; extra cores only help when the data has many partitions.

#### Task 9: Words of Unhappy Customers (Tellai El Amine)

Random samples of 50,000 negative (1–2 stars) and 50,000 positive (5 stars) reviews.
HTML tags, words of 1–2 letters and English stop words are removed, then the top 20 words are compared.

| Rank | Negative | Count | Positive | Count |
|---|---|---|---|---|
| 1 | game | 33,453 | game | 26,086 |
| 2 | one | 14,665 | great | 16,707 |
| 3 | like | 12,033 | one | 9,912 |
| 4 | work | 11,444 | like | 9,543 |
| 5 | get | 11,396 | good | 8,980 |
| 6 | even | 9,375 | games | 7,910 |
| 7 | play | 8,871 | love | 7,304 |
| 8 | controller | 8,602 | play | 6,893 |
| 9 | time | 8,302 | get | 6,376 |
| 10 | games | 7,587 | works | 6,125 |
| 11 | use | 7,411 | well | 6,117 |
| 12 | good | 7,238 | really | 6,065 |
| 13 | buy | 7,209 | time | 5,419 |
| 14 | product | 6,185 | use | 5,046 |
| 15 | really | 6,145 | controller | 4,961 |
| 16 | money | 6,012 | fun | 4,900 |
| 17 | first | 5,783 | much | 4,549 |
| 18 | bought | 5,730 | also | 4,513 |
| 19 | mouse | 5,701 | new | 4,054 |
| 20 | back | 5,582 | best | 3,842 |

**Only in the negative top 20:** work, even, buy, product, money, first, bought, mouse, back.

Unhappy customers seem to complain mostly about products that do not work properly ("work": 11,444 mentions).
Accessories stand out: "controller" appears about 1.7 times as often as in positive reviews, and "mouse" is only in the negative list.
"Money", "buy" and "back" suggest regret about the purchase or a wish to return it.
These are single words without context, so the explanations are interpretations.
The random sample depends on how Spark splits the data, so the counts can change slightly on another machine.

### Member contributions

| Member | Name | Tasks | What I did |
|---|---|---|---|
| A | SDIKI Smail | 1–3 | Loading and cleaning, Parquet copy, filtering, groupBy aggregations |
| B | Aber Abdelatif | 4–5 | Joins with the product metadata, Spark SQL query on stores |
| C | Salim Zaidi | 6–7, 8 | Yearly charts, window functions (`row_number`, `lag`), Task 8 benchmark (local[1] vs local[*], 3 runs), fixes and README |
| D | Baslimane Elhoussein | 8 | Performance comparison of Task 3 on JSON.GZ vs Parquet |
| E | Tellai El Amine | 9 | Word frequency comparison of negative and positive reviews |
