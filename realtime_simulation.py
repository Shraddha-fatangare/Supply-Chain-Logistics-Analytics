import random
import time
from collections import Counter
from datetime import datetime

cities = ["Hangzhou", "Shanghai", "Chongqing", "Yantai", "Jilin"]
counts = Counter()

print("SIMULATED REAL-TIME DELIVERY EVENT STREAM")
print("Press Ctrl+C to stop\n")

try:
    while True:
        city = random.choice(cities)
        counts[city] += 1

        print(
            f"{datetime.now().strftime('%H:%M:%S')} | "
            f"New delivery event | City: {city} | "
            f"Events received: {sum(counts.values())}"
        )

        print("City totals:", dict(counts))
        print("-" * 55)
        time.sleep(1)

except KeyboardInterrupt:
    print("\nSimulation stopped.")
    print("Final simulated counts:", dict(counts))
