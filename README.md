# DİLERSENİZ BAŞLATMADAN ÖNCE reports KLASÖRÜNÜ SİLEBİLİRSİNİZ.
# Tüm reports çıktılar data klasörünün altındaki oluşan reports klasöründe oluşacaktır.

## Veri ve Raporlar
- Input: `data/` (purchases_raw.csv, confirmed_purchases.csv, costs_daily.csv, sessions.csv)
- Output: `data/reports/`
  - purchases_curated.csv
  - reconciliation.json
  - roas_d1.json
  - roas_anomaly.json
  - arpdau_d1.json
- Output: `data`
  - af_postbacks_raw.csv

# Sistemi başlatmak için:
docker compose up --build

# Postman kullanarak postman_collection.json çıktısını import ederseniz tüm api testlerini yapabilirsiniz.


# Servis Sağlık Kontrolü (Service Health Control):
GET/
curl http://localhost:8000/

# Login & Token Al (Login & Get Token):
POST/
curl -X POST http://localhost:8000/login \
  -H "Content-Type: application/json" \
  -d '{"username":"gokhan"}'
# {"access_token":"<JWT>"}

# DİKKAT access_token'ı kopyalayıp <JWT> YERLERİNE YAPIŞTIRINIZ.

# Bakiye Görüntüleme (Get Balance):
GET/
curl http://localhost:8000/balance \
  -H "Authorization: Bearer <JWT>"

# Bakiye Artırma (Earn Balance):
POST/
curl -X POST http://localhost:8000/earn \
  -H "Authorization: Bearer <JWT>" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: earn-001" \  
  -d '{"amount": 20}'

Idempotency-Key aynı kaldığı sürece bakiye hiç bir şekilde artırılmaz her istek için yeni bir Idempotency-Key gerekli

# Event Yazma (Event):
POST/
curl -X POST http://localhost:8000/event \
  -H "Authorization: Bearer <JWT>" \
  -H "Content-Type: application/json" \
  -H "Idempotency-Key: evt-001"
  -d '{"type":"level_up","data":{"level":3}}'

# Event Listeleme (List Events):
GET/
curl "http://localhost:8000/events" \
  -H "Authorization: Bearer <JWT>"

# Track:
GET/
curl "http://localhost:8000/track?character=af_011&campaign=Campaign_A" \
  -H "Authorization: Bearer <JWT>"

# Özet İstatistikler (Get Stats):
GET/
curl http://localhost:8000/stats \
  -H "Authorization: Bearer <JWT>"

# ETL Çalıştır (Run Pipeline):
GET/
curl "http://localhost:8000/run_pipeline"




## Database e erişmek için kullanabilirsiniz (kullanıcı işlemleri için):
docker exec -it case_postgres psql -U caseuser -d casedb

# Database işlemleri


# -Tüm tabloları listeler:
\dt   

# -Tablo yapısı incelemek için:
\d users
\d events

# -Tablo içindeki verileri görmek için:
SELECT * FROM users;
SELECT * FROM events;

# Çıkış yapmak için kullanabilirsiniz.
\q