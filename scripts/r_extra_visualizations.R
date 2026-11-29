library(ggplot2)
library(dplyr)

data <- read.csv("results/r_visualizations/city_counts_5gb.csv") %>%
  arrange(desc(total_records)) %>%
  mutate(
    share_percent = total_records / sum(total_records) * 100,
    cumulative_percent = cumsum(share_percent)
  )

# 1. Bar chart with value labels
p1 <- ggplot(data, aes(x = reorder(city, total_records),
                       y = total_records)) +
  geom_col() +
  geom_text(aes(label = format(total_records, big.mark = ",")),
            hjust = -0.1, size = 3.5) +
  coord_flip() +
  scale_y_continuous(expand = expansion(mult = c(0, 0.25))) +
  labs(title = "City-wise Delivery Record Counts",
       x = "City", y = "Total records") +
  theme_minimal()

ggsave("results/r_visualizations/city_counts_labeled.png",
       p1, width = 10, height = 6, dpi = 300)

# 2. Pareto chart
p2 <- ggplot(data, aes(x = reorder(city, -total_records))) +
  geom_col(aes(y = total_records)) +
  geom_line(aes(y = cumulative_percent / 100 *
                  max(total_records)),
            group = 1) +
  geom_point(aes(y = cumulative_percent / 100 *
                   max(total_records))) +
  labs(title = "Pareto Analysis of City Records",
       subtitle = "Line represents cumulative share",
       x = "City", y = "Total records") +
  theme_minimal()

ggsave("results/r_visualizations/city_pareto.png",
       p2, width = 9, height = 6, dpi = 300)

# 3. Lollipop chart
p3 <- ggplot(data, aes(x = reorder(city, total_records),
                       y = total_records)) +
  geom_segment(aes(xend = city, y = 0,
                   yend = total_records)) +
  geom_point(size = 4) +
  coord_flip() +
  labs(title = "Lollipop Chart: City Record Counts",
       x = "City", y = "Total records") +
  theme_minimal()

ggsave("results/r_visualizations/city_lollipop.png",
       p3, width = 9, height = 6, dpi = 300)

cat("Additional charts saved successfully.\n")
