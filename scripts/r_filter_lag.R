library(dplyr)

data <- read.csv("results/r_visualizations/city_counts_5gb.csv")

# FILTER: keep cities with more than 20 million records
filtered_data <- data %>%
  filter(total_records > 20000000)

cat("\nCities with more than 20 million records:\n")
print(filtered_data)

# LAG: compare each city's count with the previous city
lag_data <- data %>%
  arrange(desc(total_records)) %>%
  mutate(
    previous_city_records = lag(total_records),
    difference_from_previous = total_records - previous_city_records
  )

cat("\nCity-wise lag comparison:\n")
print(lag_data)

write.csv(
  filtered_data,
  "results/r_visualizations/filtered_cities.csv",
  row.names = FALSE
)

write.csv(
  lag_data,
  "results/r_visualizations/city_lag_analysis.csv",
  row.names = FALSE
)

cat("\nFilter and lag analysis completed.\n")
