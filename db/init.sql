-- =============================================================================
-- CRYPTO PRICES VERİTABANI ŞEMASI
-- =============================================================================
-- Bu script, crypto_db veritabanında crypto_prices tablosunu oluşturur.
-- Docker Compose başlatıldığında otomatik olarak çalıştırılır.
-- =============================================================================

-- crypto_db veritabanına bağlan
\c crypto_db;

-- =============================================================================
-- CRYPTO_PRICES TABLOSU
-- =============================================================================
-- Bu tablo, CoinGecko API'den çekilen kripto para verilerini saklar.
-- Her kayıt, belirli bir zamandaki fiyat ve piyasa bilgilerini içerir.
-- =============================================================================

CREATE TABLE IF NOT EXISTS crypto_prices (
    -- Birincil anahtar (Primary Key) - Otomatik artan benzersiz ID
    id SERIAL PRIMARY KEY,
    
    -- Kripto para sembolü (bitcoin, ethereum vb.)
    -- NOT NULL: Bu alan boş bırakılamaz
    symbol VARCHAR(50) NOT NULL,
    
    -- USD cinsinden güncel fiyat
    -- DECIMAL(20,8): 20 basamak, 8'i ondalık (örn: 45123.45678901)
    price_usd DECIMAL(20, 8),
    
    -- Piyasa değeri (Market Cap) - Toplam dolaşımdaki değer
    -- DECIMAL(30,2): Büyük sayılar için geniş alan
    market_cap DECIMAL(30, 2),
    
    -- Son 24 saatlik işlem hacmi
    volume_24h DECIMAL(30, 2),
    
    -- Verinin çekildiği zaman damgası
    -- DEFAULT CURRENT_TIMESTAMP: Otomatik olarak şu anki zamanı ekler
    timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    
    -- 7 günlük hareketli ortalama (Moving Average)
    -- Transform aşamasında hesaplanıp eklenir
    -- NULL olabilir çünkü yeterli veri olmadan hesaplanamaz
    ma_7_day DECIMAL(20, 8)
);

-- =============================================================================
-- İNDEKSLER (Indexes)
-- =============================================================================
-- Sorgu performansını artırmak için indeksler oluşturuyoruz
-- =============================================================================

-- Sembol ve zaman damgasına göre hızlı sorgulama için bileşik indeks
-- Örnek sorgu: SELECT * FROM crypto_prices WHERE symbol = 'bitcoin' ORDER BY timestamp DESC
CREATE INDEX IF NOT EXISTS idx_crypto_prices_symbol_timestamp 
ON crypto_prices(symbol, timestamp DESC);

-- Sadece zaman damgasına göre sorgular için indeks
-- Örnek sorgu: SELECT * FROM crypto_prices WHERE timestamp > '2024-01-01'
CREATE INDEX IF NOT EXISTS idx_crypto_prices_timestamp 
ON crypto_prices(timestamp DESC);

-- =============================================================================
-- YORUM (Comments)
-- =============================================================================
-- Tablo ve sütunlar için açıklayıcı yorumlar ekliyoruz
-- Bu, veritabanı dokümantasyonu için önemlidir
-- =============================================================================

COMMENT ON TABLE crypto_prices IS 
    'CoinGecko API''den çekilen kripto para piyasa verileri';

COMMENT ON COLUMN crypto_prices.id IS 
    'Otomatik artan birincil anahtar';
    
COMMENT ON COLUMN crypto_prices.symbol IS 
    'Kripto para sembolü (örn: bitcoin, ethereum)';
    
COMMENT ON COLUMN crypto_prices.price_usd IS 
    'USD cinsinden güncel fiyat';
    
COMMENT ON COLUMN crypto_prices.market_cap IS 
    'Toplam piyasa değeri (Market Capitalization)';
    
COMMENT ON COLUMN crypto_prices.volume_24h IS 
    'Son 24 saatlik işlem hacmi';
    
COMMENT ON COLUMN crypto_prices.timestamp IS 
    'Verinin API''den çekildiği zaman damgası';
    
COMMENT ON COLUMN crypto_prices.ma_7_day IS 
    '7 günlük hareketli ortalama fiyat (Moving Average)';

-- =============================================================================
-- BAŞLANGIÇ MESAJI
-- =============================================================================
DO $$
BEGIN
    RAISE NOTICE 'crypto_prices tablosu başarıyla oluşturuldu!';
END $$;
