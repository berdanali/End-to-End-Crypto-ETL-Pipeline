# 🚀 Crypto ETL Pipeline - End-to-End Data Engineering Project

[![Python](https://img.shields.io/badge/Python-3.11-blue.svg)](https://www.python.org/)
[![Apache Airflow](https://img.shields.io/badge/Apache%20Airflow-2.8.1-orange.svg)](https://airflow.apache.org/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-15-blue.svg)](https://www.postgresql.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-blue.svg)](https://www.docker.com/)

## 📋 Proje Özeti

Bu proje, **CoinGecko API**'den kripto para piyasa verilerini otomatik olarak çeken, dönüştüren ve **PostgreSQL** veritabanına yazan production-ready bir **ETL (Extract-Transform-Load) pipeline**'ıdır. **Apache Airflow** ile orkestre edilen pipeline, saatlik periyotlarla çalışarak Bitcoin ve Ethereum fiyat verilerini toplar, 7 günlük hareketli ortalama hesaplar ve yapılandırılmış bir veri ambarında saklar.

### 🎯 Proje Hedefleri

- **Ölçeklenebilir ETL mimarisi** tasarlama ve uygulama
- **Apache Airflow** ile workflow orkestasyonu
- **Docker containerization** ile taşınabilir deployment
- **Production-grade** kod kalitesi (loglama, hata yönetimi, retry mekanizması)
- **Veri kalitesi** ve tutarlılığı sağlama

---

## 🏗️ Mimari

```
┌─────────────────┐
│  CoinGecko API  │
│   (Data Source) │
└────────┬────────┘
         │
         ▼
┌─────────────────────────────────────────┐
│         APACHE AIRFLOW                  │
│  ┌───────────────────────────────────┐  │
│  │   ETL Pipeline (Hourly Schedule)  │  │
│  │                                   │  │
│  │  1. EXTRACT                       │  │
│  │     └─ API Request (Retry Logic) │  │
│  │                                   │  │
│  │  2. TRANSFORM                     │  │
│  │     ├─ Data Cleaning              │  │
│  │     ├─ Type Conversion            │  │
│  │     └─ 7-Day Moving Average       │  │
│  │                                   │  │
│  │  3. LOAD                          │  │
│  │     └─ Bulk Insert to PostgreSQL │  │
│  └───────────────────────────────────┘  │
└─────────────────┬───────────────────────┘
                  │
                  ▼
         ┌────────────────┐
         │   PostgreSQL   │
         │  (Data Warehouse)│
         └────────────────┘
                  │
                  ▼
         ┌────────────────┐
         │    PgAdmin     │
         │ (Visualization)│
         └────────────────┘
```

---

## 🛠️ Teknoloji Stack'i

### **Data Engineering**
- **Python 3.11**: Ana programlama dili
- **Apache Airflow 2.8.1**: Workflow orkestasyonu ve zamanlama
- **Pandas**: Veri manipülasyonu ve analizi
- **SQLAlchemy**: ORM ve veritabanı bağlantısı

### **Database & Storage**
- **PostgreSQL 15**: İlişkisel veritabanı (data warehouse)
- **PgAdmin 4**: Veritabanı yönetimi ve görselleştirme

### **DevOps & Infrastructure**
- **Docker & Docker Compose**: Containerization ve orkestrasyon
- **Tenacity**: Retry mekanizması ve hata toleransı

### **API & Data Source**
- **CoinGecko API**: Gerçek zamanlı kripto para piyasa verileri
- **Requests**: HTTP client

---

## 📊 Veri Modeli

### **crypto_prices** Tablosu

| Sütun         | Tip                      | Açıklama                              |
|---------------|--------------------------|---------------------------------------|
| `id`          | SERIAL PRIMARY KEY       | Otomatik artan benzersiz ID           |
| `symbol`      | VARCHAR(50) NOT NULL     | Kripto para sembolü (bitcoin, ethereum) |
| `price_usd`   | NUMERIC(20, 8)           | USD cinsinden fiyat                   |
| `market_cap`  | NUMERIC(30, 2)           | Piyasa değeri (USD)                   |
| `volume_24h`  | NUMERIC(30, 2)           | 24 saatlik işlem hacmi (USD)          |
| `ma_7_day`    | NUMERIC(20, 8)           | 7 günlük hareketli ortalama           |
| `timestamp`   | TIMESTAMP NOT NULL       | Veri çekilme zamanı (UTC)             |

**İndeksler:**
- `idx_symbol_timestamp`: (symbol, timestamp DESC) - Hızlı zaman serisi sorguları için

---

## 🔄 ETL Pipeline Detayları

### **1. EXTRACT (Veri Çekme)**
- **Kaynak**: CoinGecko Public API (`/simple/price` endpoint)
- **Veri**: Bitcoin ve Ethereum için:
  - Güncel fiyat (USD)
  - Piyasa değeri
  - 24 saatlik işlem hacmi
- **Hata Yönetimi**: 
  - Exponential backoff ile 3 retry
  - Timeout: 30 saniye
  - Rate limit kontrolü

### **2. TRANSFORM (Veri Dönüştürme)**
- **Veri Temizleme**:
  - Null değer kontrolü
  - Veri tipi dönüşümleri (string → numeric)
  - Timestamp standardizasyonu (UTC)
- **Feature Engineering**:
  - 7 günlük Simple Moving Average (SMA) hesaplama
  - Günlük ortalama fiyat agregasyonu
- **Veri Validasyonu**:
  - Eksik değer loglama
  - Aykırı değer tespiti

### **3. LOAD (Veri Yükleme)**
- **Metod**: Bulk insert (pandas `to_sql` method='multi')
- **Mod**: Append (mevcut verileri koruma)
- **Connection Pooling**: 5 connection, max 10 overflow
- **Transaction Management**: Otomatik commit/rollback

---

## 🚀 Kurulum ve Çalıştırma

### **Ön Gereksinimler**
- Docker Desktop (Windows/Mac) veya Docker Engine (Linux)
- PostgreSQL 15 (yerel kurulum)
- Git

### **1. Projeyi Klonlayın**
```bash
git clone https://github.com/yourusername/crypto-etl-pipeline.git
cd crypto-etl-pipeline
```

### **2. Ortam Değişkenlerini Yapılandırın**
`.env` dosyasını düzenleyin:
```bash
# PostgreSQL Bağlantı Bilgileri
CRYPTO_DB_HOST=host.docker.internal  # Docker için
CRYPTO_DB_PORT=5432
CRYPTO_DB_NAME=crypto_db
CRYPTO_DB_USER=your_username
CRYPTO_DB_PASSWORD=your_password
```

### **3. Veritabanını Hazırlayın**
```bash
# PostgreSQL'e bağlanın
psql -U postgres

# Veritabanı ve tabloyu oluşturun
CREATE DATABASE crypto_db;
\c crypto_db

CREATE TABLE crypto_prices (
    id SERIAL PRIMARY KEY,
    symbol VARCHAR(50) NOT NULL,
    price_usd NUMERIC(20, 8),
    market_cap NUMERIC(30, 2),
    volume_24h NUMERIC(30, 2),
    ma_7_day NUMERIC(20, 8),
    timestamp TIMESTAMP NOT NULL
);

CREATE INDEX idx_symbol_timestamp ON crypto_prices(symbol, timestamp DESC);
```

### **4. Docker Container'ları Başlatın**
```bash
# Container'ları build edin ve başlatın
docker-compose up -d

# Logları kontrol edin
docker-compose logs -f airflow-webserver
```

### **5. Airflow UI'a Erişin**
- **URL**: http://localhost:8080
- **Kullanıcı Adı**: `airflow`
- **Şifre**: `airflow`

### **6. DAG'ı Aktifleştirin**
1. Airflow UI'da `crypto_etl_dag` DAG'ını bulun
2. Toggle switch ile aktifleştirin
3. "Trigger DAG" butonuna tıklayarak manuel çalıştırın

### **7. Verileri Görüntüleyin**
**PgAdmin ile:**
- **URL**: http://localhost:5050
- **Email**: `admin@admin.com`
- **Şifre**: `admin`

**SQL Sorgusu:**
```sql
SELECT 
    symbol,
    price_usd,
    ma_7_day,
    timestamp
FROM crypto_prices
ORDER BY timestamp DESC
LIMIT 10;
```

---

## 📁 Proje Yapısı

```
crypto-etl-pipeline/
│
├── dags/
│   └── crypto_etl_dag.py          # Airflow DAG tanımı
│
├── scripts/
│   └── etl_script.py              # ETL pipeline ana kodu
│
├── db/
│   └── init.sql                   # Veritabanı şema scripti
│
├── logs/                          # Airflow log dosyaları
├── plugins/                       # Airflow custom plugin'ler
│
├── docker-compose.yml             # Docker orkestrasyon dosyası
├── Dockerfile                     # Custom Airflow image
├── requirements.txt               # Python bağımlılıkları
├── .env                           # Ortam değişkenleri (git'e eklenmez)
└── README.md                      # Proje dokümantasyonu
```

---

## 🔍 Özellikler

### **Production-Ready Kod Kalitesi**
- ✅ **Comprehensive Logging**: Her aşamada detaylı loglama
- ✅ **Error Handling**: Try-except blokları ve özel exception'lar
- ✅ **Retry Mechanism**: Tenacity ile exponential backoff
- ✅ **Type Hints**: Tüm fonksiyonlarda tip belirtimi
- ✅ **Docstrings**: Google style dokümantasyon

### **Ölçeklenebilirlik**
- ✅ **Modüler Mimari**: Extract, Transform, Load sınıfları ayrı
- ✅ **Configuration Management**: Merkezi Config sınıfı
- ✅ **Connection Pooling**: Veritabanı bağlantı havuzu
- ✅ **Containerization**: Docker ile izole ortam

### **Monitoring & Observability**
- ✅ **Airflow UI**: DAG çalışma durumu ve loglar
- ✅ **PgAdmin**: Veritabanı monitoring
- ✅ **Structured Logging**: Timestamp, log level, mesaj
- ✅ **XCom**: Task'lar arası veri paylaşımı

---

## 📈 Örnek Kullanım Senaryoları

### **1. Fiyat Trend Analizi**
```sql
-- Son 7 günün fiyat trendi
SELECT 
    symbol,
    DATE(timestamp) as date,
    AVG(price_usd) as avg_price,
    MIN(price_usd) as min_price,
    MAX(price_usd) as max_price
FROM crypto_prices
WHERE timestamp >= NOW() - INTERVAL '7 days'
GROUP BY symbol, DATE(timestamp)
ORDER BY date DESC;
```

### **2. Hareketli Ortalama Karşılaştırması**
```sql
-- Fiyat vs MA karşılaştırması (alım/satım sinyali)
SELECT 
    symbol,
    price_usd,
    ma_7_day,
    CASE 
        WHEN price_usd > ma_7_day THEN 'BUY Signal'
        WHEN price_usd < ma_7_day THEN 'SELL Signal'
        ELSE 'HOLD'
    END as signal,
    timestamp
FROM crypto_prices
WHERE timestamp >= NOW() - INTERVAL '1 day'
ORDER BY timestamp DESC;
```

### **3. Volatilite Analizi**
```sql
-- 24 saatlik fiyat volatilitesi
SELECT 
    symbol,
    STDDEV(price_usd) as price_volatility,
    AVG(volume_24h) as avg_volume
FROM crypto_prices
WHERE timestamp >= NOW() - INTERVAL '1 day'
GROUP BY symbol;
```

---

## 🎓 Öğrenilen Kavramlar

Bu proje aşağıdaki Data Engineering konseptlerini kapsar:

- **ETL Pipeline Design**: Modüler ve ölçeklenebilir pipeline mimarisi
- **Workflow Orchestration**: Apache Airflow ile DAG tasarımı
- **Data Modeling**: İlişkisel veritabanı şema tasarımı
- **Error Handling**: Retry logic, exponential backoff
- **Containerization**: Docker multi-container orchestration
- **Data Quality**: Validation, cleaning, transformation
- **Time Series Data**: Timestamp indexing, moving averages
- **API Integration**: RESTful API consumption, rate limiting
- **SQL Optimization**: Indexing, query performance
- **Logging & Monitoring**: Structured logging, observability

---

## 🔧 Gelecek Geliştirmeler

- [ ] **Daha Fazla Kripto Para**: Top 10 kripto para desteği
- [ ] **Advanced Analytics**: RSI, MACD gibi teknik indikatörler
- [ ] **Data Visualization**: Grafana/Metabase dashboard entegrasyonu
- [ ] **Alerting System**: Fiyat threshold alert'leri
- [ ] **Data Lake Integration**: S3/MinIO ile raw data archiving
- [ ] **dbt Integration**: SQL-based transformation layer
- [ ] **CI/CD Pipeline**: GitHub Actions ile otomatik deployment
- [ ] **Unit Tests**: Pytest ile test coverage
- [ ] **Data Lineage**: Apache Atlas entegrasyonu

---

## 📝 Lisans

Bu proje MIT lisansı altında açık kaynaklıdır.

---

## 👤 İletişim

**Berdan** - Data Engineer

- 📧 Email: your.email@example.com
- 💼 LinkedIn: [linkedin.com/in/yourprofile](https://linkedin.com/in/yourprofile)
- 🐙 GitHub: [@yourusername](https://github.com/yourusername)

---

## 🙏 Teşekkürler

- [CoinGecko](https://www.coingecko.com/) - Ücretsiz kripto para API'si
- [Apache Airflow](https://airflow.apache.org/) - Workflow orchestration
- [PostgreSQL](https://www.postgresql.org/) - Güçlü açık kaynak veritabanı

---

**⭐ Bu projeyi beğendiyseniz, star vermeyi unutmayın!**
