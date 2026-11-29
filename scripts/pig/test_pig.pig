cities = LOAD 'results/city_counts_5gb.tsv'
    USING PigStorage('\t')
    AS (city:chararray, total_records:long);

DUMP cities;
