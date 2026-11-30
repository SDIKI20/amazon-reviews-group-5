# amazon-reviews
Big Data Project - Amazon Review Sentiment
# Author SDIKI SMAIL  
## Tasks 1–3: Data Cleaning, Filtering, and Grouping

### Task 1: Loading and Cleaning
- Loaded the Amazon Video Games reviews dataset using PySpark.
- Removed the `images` column and reviews with empty text.
- Created `date` and `year` from the timestamp.
- Saved the cleaned data as Parquet and read it back.
- Rows before cleaning: 4,624,615
- Rows after cleaning: 4,620,997
- Date range: 1998-11-17 to 2023-09-12

### Task 2: Filtering and Sorting
- Selected the 10 reviews with the highest helpful votes.
- Calculated the count and percentage of verified purchases.
- Counted reviews containing "refund" and those rated 1 or 2 stars.

### Task 3: Grouping with groupBy
- Calculated review counts and percentages by rating.
- Calculated average review text length by rating.
- Compared average ratings for verified and non-verified purchases.