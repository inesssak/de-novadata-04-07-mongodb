import json
import os
from datetime import datetime, timedelta

from pymongo import MongoClient, errors

# Подключение к MongoDB
client = MongoClient("mongodb://localhost:27017/")
db = client["my_database"]

# Получаем коллекцию с событиями пользователей
user_events = db["user_events"]
# Получаем (создаем) архивную коллекцию, настраиваем индекс
archived_users = db["archived_users"]
archived_users.create_index("user_id", unique=True)
# archived_users.drop()

today = datetime.now()
today_str = today.strftime("%Y-%m-%d")

# Пайплайн агрегации
pipeline = [
    {   # отбираем документы, в которых пользователи зарегистрировались более 30 дней назад
        "$match": {"user_info.registration_date": {"$lt": today - timedelta(days=30)}}
    },
    {   # сортируем документы по убыванию event_time
        "$sort": {"event_time": -1}
    },
    {   # группируем документы по user_id, отбираем первый документ
        "$group": {
            "_id": "$user_id",
            "max_event_time": {"$max": "$event_time"},
            "first_doc": {"$first": "$$ROOT"}
        }
    } ,
    {   # отбираем документы, в которых пользователи не проявляли активность последние 14 дней
        "$match": {"max_event_time": {"$lt": today - timedelta(days=14)}}
    },
    {   # оставляем только user_id
        "$project":{
            "user_id": "$_id",
            "_id": 0
        }
    }
]

# Архивируем пользователей
insert_data = [{"user_id": doc["user_id"], "insert_date": today} for doc in user_events.aggregate(pipeline)]
try:
    archived_users.insert_many(insert_data, ordered=False) # ordered=False, чтобы не останавливать вставку при возникновении ошибок
    print("Неактивные пользователи перемещены в архивную коллекцию archived_users")
except errors.BulkWriteError as e:
    print(e.details) # логируем
    pass # скипаем

# Достаем из коллекции пользователей, которые были архивированы сегодня
archived_users_today = []
for doc in archived_users.find({"insert_date": today}):
    archived_users_today.append(doc["user_id"])

# Формируем и сохраняем отчет
data = {
    'date': today_str,
    'archived_users_count': len(archived_users_today),
    'archived_users_ids': archived_users_today
}

os.makedirs("reports")
with open(os.path.join("reports", f"{today_str}.json"), "w", encoding="utf-8") as f: # Python-объект → JSON-файл
    json.dump(data, f, indent=2, ensure_ascii=False)

print(f"""Сформирован отчет о количестве пользователей, архивированных в этот день, путь: {os.path.join("reports", f"{today_str}.json")}""")