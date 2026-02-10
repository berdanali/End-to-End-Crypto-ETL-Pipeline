"""
=============================================================================
CRYPTO ETL SCRIPT - ANA PIPELINE DOSYASI
=============================================================================
Bu script, CoinGecko API'den kripto para verilerini çekip PostgreSQL 
veritabanına yazan ETL (Extract-Transform-Load) pipeline'ını içerir.

Aşamalar:
    1. EXTRACT: CoinGecko API'den veri çekme
    2. TRANSFORM: Veriyi temizleme ve dönüştürme (MA hesaplama dahil)
    3. LOAD: PostgreSQL veritabanına yazma

Kullanım:
    python etl_script.py

Yazar: Data Engineer Portfolio Project
Tarih: 2024
=============================================================================
"""

import os
import sys
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any

import requests
import pandas as pd
import numpy as np
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError
from tenacity import retry, stop_after_attempt, wait_exponential

# =============================================================================
# LOGLAMA KONFIGÜRASYONU
# =============================================================================
# Profesyonel projelerde loglama çok önemlidir.
# Hata ayıklama ve monitoring için detaylı loglar tutuyoruz.
# =============================================================================

# Log formatı: Zaman | Seviye | Mesaj
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s | %(levelname)-8s | %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    handlers=[
        logging.StreamHandler(sys.stdout)  # Logları konsola yaz
    ]
)

# Bu script için logger objesi oluştur
logger = logging.getLogger(__name__)


# =============================================================================
# KONFİGÜRASYON
# =============================================================================
# Tüm ayarları tek bir yerde toplamak, kod bakımını kolaylaştırır.
# Environment variable'lar Docker'dan gelir, default değerler local test içindir.
# =============================================================================

class Config:
    """
    Proje konfigürasyon sınıfı.
    Environment variable'lardan değerleri alır, yoksa default kullanır.
    """
    
    # -------------------------------------------------------------------------
    # VERİTABANI AYARLARI
    # -------------------------------------------------------------------------
    # Docker Compose'dan gelen environment variable'ları oku
    # Yerel PostgreSQL kullanılıyor (host.docker.internal üzerinden)
    DB_HOST: str = os.getenv('CRYPTO_DB_HOST', 'localhost')
    DB_PORT: str = os.getenv('CRYPTO_DB_PORT', '5432')
    DB_NAME: str = os.getenv('CRYPTO_DB_NAME', 'crypto_db')
    DB_USER: str = os.getenv('CRYPTO_DB_USER', 'postgre')
    DB_PASSWORD: str = os.getenv('CRYPTO_DB_PASSWORD', 'Berdanz62')
    
    # SQLAlchemy connection string formatı
    # postgresql://kullanici:sifre@host:port/veritabani
    @classmethod
    def get_database_url(cls) -> str:
        """PostgreSQL bağlantı URL'ini oluşturur."""
        return (
            f"postgresql://{cls.DB_USER}:{cls.DB_PASSWORD}"
            f"@{cls.DB_HOST}:{cls.DB_PORT}/{cls.DB_NAME}"
        )
    
    # -------------------------------------------------------------------------
    # API AYARLARI
    # -------------------------------------------------------------------------
    # CoinGecko API - Ücretsiz, API key gerektirmez
    COINGECKO_API_URL: str = "https://api.coingecko.com/api/v3"
    
    # İzlenecek kripto paralar (CoinGecko ID'leri)
    CRYPTO_IDS: List[str] = ['bitcoin', 'ethereum']
    
    # API isteği zaman aşımı (saniye)
    API_TIMEOUT: int = 30
    
    # -------------------------------------------------------------------------
    # TRANSFORM AYARLARI
    # -------------------------------------------------------------------------
    # Hareketli ortalama için gün sayısı
    MOVING_AVERAGE_DAYS: int = 7


# =============================================================================
# EXTRACT - VERİ ÇEKME AŞAMASI
# =============================================================================

class CryptoExtractor:
    """
    CoinGecko API'den kripto para verilerini çeken sınıf.
    
    Bu sınıf aşağıdaki işlemleri yapar:
        - API'ye istek gönderir
        - Hata durumlarını yönetir (retry mekanizması)
        - JSON yanıtı parse eder
    
    Attributes:
        base_url (str): CoinGecko API base URL'i
        session (requests.Session): HTTP istekleri için session objesi
    """
    
    def __init__(self):
        """Extractor'ı başlat ve HTTP session oluştur."""
        self.base_url = Config.COINGECKO_API_URL
        self.session = requests.Session()
        
        # User-Agent header'ı ekle (bazı API'lar bunu zorunlu tutar)
        self.session.headers.update({
            'User-Agent': 'CryptoETL/1.0 (Portfolio Project)',
            'Accept': 'application/json'
        })
        
        logger.info("CryptoExtractor başlatıldı")
    
    @retry(
        stop=stop_after_attempt(3),  # Maksimum 3 deneme
        wait=wait_exponential(multiplier=1, min=2, max=10),  # Exponential backoff
        reraise=True  # Son hatayı fırlat
    )
    def _make_request(self, endpoint: str, params: Optional[Dict] = None) -> Dict:
        """
        API'ye istek gönder (retry mekanizması ile).
        
        Bu metot, geçici hatalarda (network sorunu, rate limit vb.)
        otomatik olarak tekrar dener. Her denemede bekleme süresi artar.
        
        Args:
            endpoint: API endpoint'i (örn: /simple/price)
            params: Sorgu parametreleri (örn: {'ids': 'bitcoin'})
            
        Returns:
            dict: API'den dönen JSON verisi
            
        Raises:
            requests.exceptions.RequestException: İstek başarısız olursa
        """
        url = f"{self.base_url}{endpoint}"
        
        logger.info(f"API isteği gönderiliyor: {endpoint}")
        logger.debug(f"Parametreler: {params}")
        
        try:
            response = self.session.get(
                url,
                params=params,
                timeout=Config.API_TIMEOUT
            )
            
            # HTTP hata kodlarını kontrol et (4xx, 5xx)
            response.raise_for_status()
            
            logger.info(f"API yanıtı başarılı: {response.status_code}")
            return response.json()
            
        except requests.exceptions.Timeout as e:
            logger.error(f"API zaman aşımı: {e}")
            raise
            
        except requests.exceptions.HTTPError as e:
            logger.error(f"HTTP hatası: {e}")
            # Rate limit hatası mı kontrol et
            if response.status_code == 429:
                logger.warning("Rate limit aşıldı, bekleniyor...")
            raise
            
        except requests.exceptions.RequestException as e:
            logger.error(f"İstek hatası: {e}")
            raise
    
    def get_current_prices(self, crypto_ids: List[str]) -> Dict[str, Any]:
        """
        Belirtilen kripto paralar için güncel fiyat verilerini çek.
        
        CoinGecko'nun /simple/price endpoint'ini kullanır.
        Fiyat, piyasa değeri ve 24 saatlik hacim bilgilerini alır.
        
        Args:
            crypto_ids: Kripto para ID listesi (örn: ['bitcoin', 'ethereum'])
            
        Returns:
            dict: Her kripto para için fiyat verileri
            
        Örnek yanıt:
            {
                'bitcoin': {
                    'usd': 45000.0,
                    'usd_market_cap': 850000000000,
                    'usd_24h_vol': 25000000000
                },
                'ethereum': {...}
            }
        """
        logger.info(f"Fiyat verileri çekiliyor: {crypto_ids}")
        
        # API parametreleri
        params = {
            'ids': ','.join(crypto_ids),  # Virgülle ayrılmış ID listesi
            'vs_currencies': 'usd',        # Fiyat birimi
            'include_market_cap': 'true',  # Piyasa değerini dahil et
            'include_24hr_vol': 'true'     # 24 saatlik hacmi dahil et
        }
        
        data = self._make_request('/simple/price', params)
        
        logger.info(f"{len(data)} kripto para için veri alındı")
        return data
    
    def extract(self) -> List[Dict[str, Any]]:
        """
        Ana extract metodu - Tüm kripto paralar için veri çeker.
        
        Returns:
            list: Her kripto para için bir dict içeren liste
            
        Örnek:
            [
                {
                    'symbol': 'bitcoin',
                    'price_usd': 45000.0,
                    'market_cap': 850000000000,
                    'volume_24h': 25000000000,
                    'timestamp': datetime(...)
                },
                {...}
            ]
        """
        logger.info("=== EXTRACT AŞAMASI BAŞLADI ===")
        
        # Şu anki zaman damgası
        current_timestamp = datetime.utcnow()
        
        # API'den veri çek
        raw_data = self.get_current_prices(Config.CRYPTO_IDS)
        
        # Veriyi düzenli bir listeye dönüştür
        extracted_data = []
        
        for crypto_id in Config.CRYPTO_IDS:
            if crypto_id in raw_data:
                crypto_info = raw_data[crypto_id]
                
                record = {
                    'symbol': crypto_id,
                    'price_usd': crypto_info.get('usd'),
                    'market_cap': crypto_info.get('usd_market_cap'),
                    'volume_24h': crypto_info.get('usd_24h_vol'),
                    'timestamp': current_timestamp
                }
                
                extracted_data.append(record)
                logger.info(f"✓ {crypto_id}: ${record['price_usd']:,.2f}")
            else:
                logger.warning(f"✗ {crypto_id} için veri bulunamadı")
        
        logger.info(f"=== EXTRACT TAMAMLANDI ({len(extracted_data)} kayıt) ===")
        return extracted_data


# =============================================================================
# TRANSFORM - VERİ DÖNÜŞTÜRME AŞAMASI
# =============================================================================

class CryptoTransformer:
    """
    Çekilen verileri temizleyen ve dönüştüren sınıf.
    
    Bu sınıf aşağıdaki işlemleri yapar:
        - Veri tiplerini düzeltir
        - Null/None değerleri handle eder
        - 7 günlük hareketli ortalama hesaplar
    
    Attributes:
        engine: SQLAlchemy veritabanı bağlantısı
    """
    
    def __init__(self, db_engine):
        """
        Transformer'ı başlat.
        
        Args:
            db_engine: SQLAlchemy engine objesi (MA hesaplamak için gerekli)
        """
        self.engine = db_engine
        logger.info("CryptoTransformer başlatıldı")
    
    def _get_historical_prices(self, symbol: str, days: int = 7) -> pd.DataFrame:
        """
        Veritabanından belirli bir kripto para için geçmiş fiyatları çek.
        
        Bu metot, hareketli ortalama hesaplamak için son N günün
        verilerini veritabanından alır.
        
        Args:
            symbol: Kripto para sembolü (örn: 'bitcoin')
            days: Kaç günlük veri çekileceği
            
        Returns:
            DataFrame: Geçmiş fiyat verileri
        """
        # Son N günün başlangıç tarihi
        start_date = datetime.utcnow() - timedelta(days=days)
        
        query = text("""
            SELECT symbol, price_usd, timestamp
            FROM crypto_prices
            WHERE symbol = :symbol
              AND timestamp >= :start_date
            ORDER BY timestamp DESC
        """)
        
        try:
            df = pd.read_sql(
                query,
                self.engine,
                params={'symbol': symbol, 'start_date': start_date}
            )
            logger.debug(f"{symbol} için {len(df)} geçmiş kayıt bulundu")
            return df
        except Exception as e:
            logger.warning(f"Geçmiş veri çekilemedi: {e}")
            return pd.DataFrame()
    
    def _calculate_moving_average(
        self, 
        symbol: str, 
        current_price: float,
        window: int = 7
    ) -> Optional[float]:
        """
        7 günlük hareketli ortalama (Simple Moving Average) hesapla.
        
        SMA formülü:
            SMA = (P1 + P2 + ... + Pn) / n
        
        Günde birden fazla veri noktası olabileceğinden, önce günlük
        ortalama alınır, sonra MA hesaplanır.
        
        Args:
            symbol: Kripto para sembolü
            current_price: Şu anki fiyat (ortalamaya dahil edilecek)
            window: MA pencere boyutu (gün sayısı)
            
        Returns:
            float veya None: Hesaplanan MA değeri, yeterli veri yoksa None
        """
        logger.debug(f"{symbol} için {window} günlük MA hesaplanıyor")
        
        # Geçmiş verileri çek
        historical_df = self._get_historical_prices(symbol, window)
        
        if historical_df.empty:
            logger.info(f"{symbol}: Geçmiş veri yok, MA hesaplanamıyor")
            return None
        
        # Günlük ortalama fiyatları hesapla
        # (Günde birden fazla kayıt olabilir)
        historical_df['date'] = pd.to_datetime(historical_df['timestamp']).dt.date
        daily_prices = historical_df.groupby('date')['price_usd'].mean()
        
        # Bugünün fiyatını ekle
        today = datetime.utcnow().date()
        all_prices = pd.concat([
            daily_prices,
            pd.Series([current_price], index=[today])
        ])
        
        # Son 'window' günün ortalamasını al
        if len(all_prices) >= window:
            ma_value = all_prices.tail(window).mean()
            logger.info(f"{symbol}: {window}-gün MA = ${ma_value:,.2f}")
            return float(ma_value)
        else:
            # Yeterli veri yok, mevcut verilerin ortalamasını al
            ma_value = all_prices.mean()
            logger.info(
                f"{symbol}: Yetersiz veri ({len(all_prices)}/{window} gün), "
                f"kısmi MA = ${ma_value:,.2f}"
            )
            return float(ma_value)
    
    def transform(self, raw_data: List[Dict[str, Any]]) -> pd.DataFrame:
        """
        Ana transform metodu - Veriyi temizle ve dönüştür.
        
        İşlemler:
            1. Listeyi DataFrame'e dönüştür
            2. Veri tiplerini düzelt
            3. Her kripto para için MA hesapla
            4. Null değerleri handle et
        
        Args:
            raw_data: Extract aşamasından gelen ham veri listesi
            
        Returns:
            DataFrame: Temizlenmiş ve dönüştürülmüş veri
        """
        logger.info("=== TRANSFORM AŞAMASI BAŞLADI ===")
        
        # Liste -> DataFrame dönüşümü
        df = pd.DataFrame(raw_data)
        logger.info(f"DataFrame oluşturuldu: {len(df)} satır, {len(df.columns)} sütun")
        
        # ---------------------------------------------------------------------
        # VERİ TİPLERİNİ DÜZELT
        # ---------------------------------------------------------------------
        # Sayısal sütunları float tipine dönüştür
        numeric_columns = ['price_usd', 'market_cap', 'volume_24h']
        for col in numeric_columns:
            if col in df.columns:
                df[col] = pd.to_numeric(df[col], errors='coerce')
        
        # Timestamp'i datetime tipine dönüştür
        if 'timestamp' in df.columns:
            df['timestamp'] = pd.to_datetime(df['timestamp'])
        
        # ---------------------------------------------------------------------
        # HAREKETLİ ORTALAMA HESAPLA
        # ---------------------------------------------------------------------
        # Her kripto para için 7 günlük MA hesapla
        ma_values = []
        for _, row in df.iterrows():
            ma = self._calculate_moving_average(
                symbol=row['symbol'],
                current_price=row['price_usd'],
                window=Config.MOVING_AVERAGE_DAYS
            )
            ma_values.append(ma)
        
        df['ma_7_day'] = ma_values
        
        # ---------------------------------------------------------------------
        # VERİ KALİTESİ KONTROLÜ
        # ---------------------------------------------------------------------
        # Eksik değerleri logla
        null_counts = df.isnull().sum()
        if null_counts.any():
            logger.warning(f"Eksik değerler: {null_counts.to_dict()}")
        
        logger.info("=== TRANSFORM TAMAMLANDI ===")
        logger.info(f"DataFrame özeti:\n{df.to_string()}")
        
        return df


# =============================================================================
# LOAD - VERİ YAZMA AŞAMASI
# =============================================================================

class CryptoLoader:
    """
    Dönüştürülmüş verileri PostgreSQL veritabanına yazan sınıf.
    
    Attributes:
        engine: SQLAlchemy veritabanı bağlantısı
        table_name: Hedef tablo adı
    """
    
    def __init__(self, db_engine, table_name: str = 'crypto_prices'):
        """
        Loader'ı başlat.
        
        Args:
            db_engine: SQLAlchemy engine objesi
            table_name: Verilerin yazılacağı tablo adı
        """
        self.engine = db_engine
        self.table_name = table_name
        logger.info(f"CryptoLoader başlatıldı (tablo: {table_name})")
    
    def load(self, df: pd.DataFrame) -> int:
        """
        DataFrame'i veritabanına yaz.
        
        Pandas'ın to_sql metodu kullanılır. Her çalışmada yeni satırlar
        eklenir (append mode). Duplicate kontrolü yapılmaz çünkü
        her timestamp farklı olacaktır.
        
        Args:
            df: Yazılacak DataFrame
            
        Returns:
            int: Yazılan satır sayısı
            
        Raises:
            SQLAlchemyError: Veritabanı hatası durumunda
        """
        logger.info("=== LOAD AŞAMASI BAŞLADI ===")
        
        if df.empty:
            logger.warning("DataFrame boş, yazılacak veri yok")
            return 0
        
        try:
            # DataFrame'i veritabanına yaz
            # if_exists='append': Mevcut tabloya ekle
            # index=False: DataFrame index'ini sütun olarak yazma
            rows_written = df.to_sql(
                name=self.table_name,
                con=self.engine,
                if_exists='append',
                index=False,
                method='multi'  # Toplu insert (performans için)
            )
            
            # to_sql None döndürebilir, bu durumda len(df) kullan
            rows_written = rows_written if rows_written else len(df)
            
            logger.info(f"✓ {rows_written} satır veritabanına yazıldı")
            logger.info(f"=== LOAD TAMAMLANDI ===")
            
            return rows_written
            
        except SQLAlchemyError as e:
            logger.error(f"Veritabanı hatası: {e}")
            raise


# =============================================================================
# ANA ETL PIPELINE SINIFI
# =============================================================================

class CryptoETLPipeline:
    """
    ETL Pipeline'ını orkestre eden ana sınıf.
    
    Extract, Transform ve Load aşamalarını sırayla çalıştırır.
    Hata durumlarını yönetir ve özet rapor oluşturur.
    
    Kullanım:
        pipeline = CryptoETLPipeline()
        pipeline.run()
    """
    
    def __init__(self):
        """Pipeline bileşenlerini başlat."""
        logger.info("=" * 60)
        logger.info("CRYPTO ETL PIPELINE BAŞLATILIYOR")
        logger.info("=" * 60)
        
        # Veritabanı bağlantısını oluştur
        self.db_url = Config.get_database_url()
        logger.info(f"Veritabanı: {Config.DB_HOST}:{Config.DB_PORT}/{Config.DB_NAME}")
        
        try:
            self.engine = create_engine(
                self.db_url,
                pool_pre_ping=True,  # Bağlantı sağlığını kontrol et
                pool_size=5,          # Connection pool boyutu
                max_overflow=10       # Maksimum ek bağlantı
            )
            # Bağlantıyı test et
            with self.engine.connect() as conn:
                conn.execute(text("SELECT 1"))
            logger.info("✓ Veritabanı bağlantısı başarılı")
        except Exception as e:
            logger.error(f"✗ Veritabanı bağlantı hatası: {e}")
            raise
        
        # ETL bileşenlerini oluştur
        self.extractor = CryptoExtractor()
        self.transformer = CryptoTransformer(self.engine)
        self.loader = CryptoLoader(self.engine)
    
    def run(self) -> Dict[str, Any]:
        """
        ETL Pipeline'ını çalıştır.
        
        Aşamalar:
            1. Extract: API'den veri çek
            2. Transform: Veriyi dönüştür
            3. Load: Veritabanına yaz
        
        Returns:
            dict: Pipeline çalışma özeti
            
        Örnek:
            {
                'status': 'success',
                'records_extracted': 2,
                'records_loaded': 2,
                'duration_seconds': 5.3,
                'timestamp': '2024-01-15 10:30:00'
            }
        """
        start_time = datetime.utcnow()
        result = {
            'status': 'unknown',
            'records_extracted': 0,
            'records_loaded': 0,
            'duration_seconds': 0,
            'timestamp': start_time.strftime('%Y-%m-%d %H:%M:%S'),
            'errors': []
        }
        
        try:
            # -----------------------------------------------------------------
            # AŞAMA 1: EXTRACT
            # -----------------------------------------------------------------
            raw_data = self.extractor.extract()
            result['records_extracted'] = len(raw_data)
            
            if not raw_data:
                logger.warning("Extract aşaması veri döndürmedi!")
                result['status'] = 'no_data'
                return result
            
            # -----------------------------------------------------------------
            # AŞAMA 2: TRANSFORM
            # -----------------------------------------------------------------
            transformed_df = self.transformer.transform(raw_data)
            
            # -----------------------------------------------------------------
            # AŞAMA 3: LOAD
            # -----------------------------------------------------------------
            rows_written = self.loader.load(transformed_df)
            result['records_loaded'] = rows_written
            
            # -----------------------------------------------------------------
            # SONUÇ
            # -----------------------------------------------------------------
            result['status'] = 'success'
            
        except requests.exceptions.RequestException as e:
            logger.error(f"API hatası: {e}")
            result['status'] = 'api_error'
            result['errors'].append(str(e))
            raise
            
        except SQLAlchemyError as e:
            logger.error(f"Veritabanı hatası: {e}")
            result['status'] = 'db_error'
            result['errors'].append(str(e))
            raise
            
        except Exception as e:
            logger.error(f"Beklenmeyen hata: {e}")
            result['status'] = 'error'
            result['errors'].append(str(e))
            raise
            
        finally:
            # Çalışma süresini hesapla
            end_time = datetime.utcnow()
            result['duration_seconds'] = (end_time - start_time).total_seconds()
            
            # Özet raporu logla
            logger.info("=" * 60)
            logger.info("PIPELINE ÖZET RAPORU")
            logger.info("=" * 60)
            logger.info(f"Durum: {result['status']}")
            logger.info(f"Çekilen kayıt: {result['records_extracted']}")
            logger.info(f"Yazılan kayıt: {result['records_loaded']}")
            logger.info(f"Süre: {result['duration_seconds']:.2f} saniye")
            logger.info("=" * 60)
        
        return result


# =============================================================================
# SCRIPT GİRİŞ NOKTASI
# =============================================================================

def main():
    """
    Script ana fonksiyonu.
    
    Bu fonksiyon doğrudan script çalıştırıldığında veya
    Airflow tarafından çağrıldığında çalışır.
    """
    logger.info("Script başlatıldı")
    
    try:
        # Pipeline'ı oluştur ve çalıştır
        pipeline = CryptoETLPipeline()
        result = pipeline.run()
        
        # Başarı durumunu döndür
        if result['status'] == 'success':
            logger.info("Pipeline başarıyla tamamlandı!")
            return 0  # Başarı çıkış kodu
        else:
            logger.warning(f"Pipeline tamamlandı: {result['status']}")
            return 1  # Hata çıkış kodu
            
    except Exception as e:
        logger.error(f"Pipeline başarısız: {e}")
        return 1  # Hata çıkış kodu


# Script doğrudan çalıştırıldığında main() fonksiyonunu çağır
if __name__ == '__main__':
    exit_code = main()
    sys.exit(exit_code)
