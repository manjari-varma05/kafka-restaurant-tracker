import pandas as pd
import random

restaurants = [
    "KFC", "Dominos", "Truffles", "Meghana Foods", "Empire Restaurant",
    "Burger King", "Pizza Hut", "Cafe Coffee Day", "Barbeque Nation",
    "Udupi Palace", "Subway", "McDonalds", "Taco Bell", "Biryani Zone"
]

locations = [
    "BTM", "Indiranagar", "Koramangala", "Whitefield",
    "Marathahalli", "MG Road", "Jayanagar", "HSR Layout"
]

data = []

for i in range(1000):
    data.append({
        "name": random.choice(restaurants),
        "rate": round(random.uniform(3.5, 4.8), 1),
        "approx_cost(for two people)": random.randint(200, 800),
        "location": random.choice(locations)
    })

df = pd.DataFrame(data)
df.to_csv("zomato.csv", index=False)

print("1000 records generated successfully!")