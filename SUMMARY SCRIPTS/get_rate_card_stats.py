import duckdb

db_path = "F:\\Data_Analytics_Dashboard_API_Weekly\\Data_Analytics_Dashboard_API_Weekly\\Data\\flipkart_rate_card_database_updated\\commission_20260802.duckdb"
con = duckdb.connect(db_path, read_only=True)

result = con.execute("""
    DESCRIBE data
""").fetchall()

for row in result:
    print(f"{row[0]}: {row[1]}")

con.close()