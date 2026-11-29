library(ggplot2)
library(dplyr)

# Read Hadoop MapReduce output
data <- read.delim(
  "results/city_counts_5gb.tsv",
  header = FALSE,
  sep = "\t",
  col.names = c("city", "total_records")
)

# Prepare data
data$total_records <- as.numeric(data$total_records)
data <- data %>% arrange(desc(total_records))

# Save a clean results table
write.csv(
  data,
  "results/r_visualizations/city_counts_5gb.csv",
  row.names = FALSE
)

# Chart 1: Bar chart
p1 <- ggplot(data, aes(x = reorder(city, total_records),
                       y = total_records)) +
  geom_col() +
  coord_flip() +
  labs(
    title = "Delivery Records by City",
    subtitle = "Analysis of Hadoop MapReduce output",
    x = "City",
    y = "Total Records"
  ) +
  theme_minimal()

ggsave(
  "results/r_visualizations/city_counts_bar.png",
  p1, width = 9, height = 6, dpi = 300
)

# Chart 2: Pie chart
p2 <- ggplot(data, aes(x = "", y = total_records, fill = city)) +
  geom_col(width = 1) +
  coord_polar(theta = "y") +
  labs(
    title = "City-wise Share of Delivery Records",
    fill = "City"
  ) +
  theme_void()

ggsave(
  "results/r_visualizations/city_counts_pie.png",
  p2, width = 8, height = 6, dpi = 300
)

cat("R visualization completed successfully!\n")
cat("Total records:", sum(data$total_records), "\n")
cat("Files saved in results/r_visualizations/\n")
