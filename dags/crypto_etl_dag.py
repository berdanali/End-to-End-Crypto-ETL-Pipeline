"""
=============================================================================
CRYPTO ETL DAG - AIRFLOW ZAMANLAYICI TANIMLAMASI
=============================================================================
Bu dosya, Crypto ETL Pipeline'ını her saat başı çalıştıran Airflow DAG'ını
tanımlar.

DAG (Directed Acyclic Graph):
    Airflow'da bir iş akışını temsil eden, yönlendirilmiş döngüsüz grafik.
    Her node bir task'i, edge'ler ise bağımlılıkları temsil eder.

Kullanım:
    Bu dosyayı dags/ klasörüne koyun, Airflow otomatik olarak algılar.
    
Airflow UI Erişimi:
    http://localhost:8080
    Kullanıcı: airflow
    Şifre: airflow

Yazar: Data Engineer Portfolio Project
Tarih: 2024
=============================================================================
"""

import os
import sys
from datetime import datetime, timedelta

# Airflow importları
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator

# =============================================================================
# DAG VARSAYILAN AYARLARI (Default Arguments)
# =============================================================================
# Bu ayarlar DAG içindeki tüm task'lara uygulanır.
# Her task bu ayarları override edebilir.
# =============================================================================

default_args = {
    # -------------------------------------------------------------------------
    # TEMEL AYARLAR
    # -------------------------------------------------------------------------
    
    # DAG sahibi - Hata durumunda bildirim için kullanılır
    'owner': 'data-engineer',
    
    # DAG'ın başlangıç tarihi
    # NOT: Bu tarih geçmişte olmalı, aksi halde DAG çalışmaz
    'start_date': datetime(2024, 1, 1),
    
    # -------------------------------------------------------------------------
    # RETRY (YENİDEN DENEME) AYARLARI
    # -------------------------------------------------------------------------
    
    # Task başarısız olursa kaç kez yeniden denenecek
    'retries': 3,
    
    # Yeniden denemeler arası bekleme süresi
    'retry_delay': timedelta(minutes=5),
    
    # Maksimum retry gecikmesi (exponential backoff için)
    'max_retry_delay': timedelta(minutes=30),
    
    # Retry'lar arasında exponential backoff uygula
    'retry_exponential_backoff': True,
    
    # -------------------------------------------------------------------------
    # BAĞIMLILIK AYARLARI
    # -------------------------------------------------------------------------
    
    # Önceki task başarısız olsa bile bu task'ı çalıştır
    'depends_on_past': False,
    
    # -------------------------------------------------------------------------
    # E-POSTA BİLDİRİM AYARLARI (Opsiyonel)
    # -------------------------------------------------------------------------
    # Production ortamında bu ayarları aktif edin
    
    # Hata durumunda e-posta gönder
    'email_on_failure': False,
    
    # Retry durumunda e-posta gönder
    'email_on_retry': False,
    
    # Bildirim gönderilecek e-posta adresleri
    # 'email': ['data-team@company.com'],
}

# =============================================================================
# ETL FONKSİYONU
# =============================================================================
# PythonOperator tarafından çağrılacak fonksiyon.
# Bu fonksiyon ETL scriptini import edip çalıştırır.
# =============================================================================

def run_crypto_etl(**context):
    """
    Crypto ETL Pipeline'ını çalıştır.
    
    Bu fonksiyon Airflow PythonOperator tarafından çağrılır.
    ETL scriptini import edip main fonksiyonunu çalıştırır.
    
    Args:
        **context: Airflow execution context (task instance, dag run vb.)
                   {{ ds }}, {{ execution_date }} gibi değişkenlere erişim sağlar
    
    Returns:
        dict: Pipeline çalışma özeti
        
    Raises:
        Exception: Pipeline başarısız olursa
    """
    import logging
    logger = logging.getLogger(__name__)
    
    # Airflow context bilgilerini logla
    execution_date = context.get('execution_date', 'unknown')
    task_instance = context.get('task_instance')
    
    logger.info("=" * 60)
    logger.info("AIRFLOW CRYPTO ETL TASK BAŞLADI")
    logger.info("=" * 60)
    logger.info(f"Execution Date: {execution_date}")
    logger.info(f"Task Instance: {task_instance}")
    
    # -------------------------------------------------------------------------
    # ETL SCRIPTINI IMPORT ET VE ÇALIŞTIR
    # -------------------------------------------------------------------------
    # Scripts klasörünü Python path'e ekle
    scripts_path = '/opt/airflow/scripts'
    if scripts_path not in sys.path:
        sys.path.insert(0, scripts_path)
    
    try:
        # ETL modülünü import et
        from etl_script import CryptoETLPipeline
        
        # Pipeline'ı oluştur ve çalıştır
        pipeline = CryptoETLPipeline()
        result = pipeline.run()
        
        # Sonucu XCom'a kaydet (diğer task'lar tarafından okunabilir)
        if task_instance:
            task_instance.xcom_push(key='etl_result', value=result)
        
        logger.info(f"Pipeline sonucu: {result}")
        
        # Başarı kontrolü
        if result['status'] != 'success':
            raise Exception(f"Pipeline başarısız: {result['status']}")
        
        return result
        
    except ImportError as e:
        logger.error(f"ETL script import hatası: {e}")
        logger.error(f"Python path: {sys.path}")
        raise
        
    except Exception as e:
        logger.error(f"ETL çalıştırma hatası: {e}")
        raise


# =============================================================================
# DAG TANIMLAMASI
# =============================================================================
# DAG: Directed Acyclic Graph - Airflow'da iş akışını temsil eder
# =============================================================================

# DAG context manager ile tanımla
# Bu yöntem, task'ları otomatik olarak DAG'a bağlar
with DAG(
    # -------------------------------------------------------------------------
    # DAG KİMLİĞİ
    # -------------------------------------------------------------------------
    
    # DAG'ın benzersiz ID'si (Airflow UI'da görünür)
    dag_id='crypto_etl_dag',
    
    # DAG açıklaması (UI'da görünür)
    description='CoinGecko API\'den kripto para verilerini çeker ve PostgreSQL\'e yazar',
    
    # -------------------------------------------------------------------------
    # ZAMANLAMA AYARLARI
    # -------------------------------------------------------------------------
    
    # Çalışma sıklığı: Her saat başı
    # Cron formatı: dakika saat gün ay hafta_günü
    # '@hourly' = '0 * * * *' (her saatin başında)
    schedule_interval='@hourly',
    
    # Default arguments (yukarıda tanımlandı)
    default_args=default_args,
    
    # -------------------------------------------------------------------------
    # CATCHUP AYARI (ÇOK ÖNEMLİ!)
    # -------------------------------------------------------------------------
    # catchup=False: Geçmişe dönük çalışma yapma
    # True olsaydı, start_date'ten bugüne kadar tüm saatler için çalışırdı!
    catchup=False,
    
    # -------------------------------------------------------------------------
    # DİĞER AYARLAR
    # -------------------------------------------------------------------------
    
    # DAG etiketleri (UI'da filtreleme için)
    tags=['crypto', 'etl', 'portfolio', 'coingecko'],
    
    # Aynı anda kaç DAG instance'ı çalışabilir
    max_active_runs=1,
    
    # Varsayılan olarak task'ları başlat mı
    # False = Manuel olarak enable edilmeli
    is_paused_upon_creation=True,
    
) as dag:
    
    # =========================================================================
    # TASK TANIMLAMALARI
    # =========================================================================
    
    # -------------------------------------------------------------------------
    # TASK 1: BAŞLANGIÇ (Start Task)
    # -------------------------------------------------------------------------
    # DummyOperator: Hiçbir şey yapmaz, sadece akış kontrolü için kullanılır
    # Karmaşık DAG'larda başlangıç noktası olarak faydalıdır
    # -------------------------------------------------------------------------
    
    start_task = DummyOperator(
        task_id='start',
        doc='Pipeline başlangıç noktası'
    )
    
    # -------------------------------------------------------------------------
    # TASK 2: ETL PIPELINE'I ÇALIŞTIR
    # -------------------------------------------------------------------------
    # PythonOperator: Python fonksiyonunu çalıştırır
    # Bu task, ana ETL işlemini gerçekleştirir
    # -------------------------------------------------------------------------
    
    etl_task = PythonOperator(
        task_id='run_crypto_etl',
        
        # Çalıştırılacak Python fonksiyonu
        python_callable=run_crypto_etl,
        
        # Fonksiyona Airflow context'ini geçir
        # Bu sayede execution_date, task_instance gibi bilgilere erişilebilir
        provide_context=True,
        
        # Task'a özel retry ayarları (default_args'ı override eder)
        retries=3,
        retry_delay=timedelta(minutes=2),
        
        # Task zaman aşımı (çok uzun sürerse iptal et)
        execution_timeout=timedelta(minutes=10),
        
        # Task dokümantasyonu
        doc_md="""
        ## Crypto ETL Task
        
        Bu task aşağıdaki işlemleri gerçekleştirir:
        
        1. **Extract**: CoinGecko API'den Bitcoin ve Ethereum verilerini çeker
        2. **Transform**: 7 günlük hareketli ortalama hesaplar
        3. **Load**: Verileri PostgreSQL veritabanına yazar
        
        ### Bağımlılıklar
        - PostgreSQL veritabanı çalışıyor olmalı
        - `crypto_prices` tablosu mevcut olmalı
        - CoinGecko API erişilebilir olmalı
        
        ### XCom Çıktıları
        - `etl_result`: Pipeline çalışma özeti (status, records_loaded vb.)
        """
    )
    
    # -------------------------------------------------------------------------
    # TASK 3: BİTİŞ (End Task)
    # -------------------------------------------------------------------------
    
    end_task = DummyOperator(
        task_id='end',
        doc='Pipeline bitiş noktası'
    )
    
    # =========================================================================
    # TASK BAĞIMLILIKLARI (Dependencies)
    # =========================================================================
    # >> operatörü: "önce bu, sonra şu" anlamına gelir
    # start_task >> etl_task : start_task bittikten sonra etl_task çalışır
    # =========================================================================
    
    start_task >> etl_task >> end_task


# =============================================================================
# DAG DOKÜMANTASYONU
# =============================================================================
# Airflow UI'da "Docs" sekmesinde görünür
# =============================================================================

dag.doc_md = """
# 🚀 Crypto ETL Pipeline DAG

## 📋 Genel Bakış

Bu DAG, CoinGecko API'den kripto para piyasa verilerini çekerek PostgreSQL 
veritabanına yazan otomatik bir ETL pipeline'ıdır.

## ⏰ Çalışma Zamanlaması

- **Sıklık**: Her saat başı (`@hourly`)
- **Zaman Dilimi**: UTC
- **Catchup**: Kapalı (geçmişe dönük çalışmaz)

## 🔧 Yapılandırma

| Parametre | Değer |
|-----------|-------|
| Retry Sayısı | 3 |
| Retry Aralığı | 5 dakika |
| Execution Timeout | 10 dakika |
| Max Active Runs | 1 |

## 📊 Veri Akışı

```
CoinGecko API → Extract → Transform → Load → PostgreSQL
```

## 🎯 Hedef Kripto Paralar

- Bitcoin (BTC)
- Ethereum (ETH)

## 📁 İlgili Dosyalar

- ETL Script: `/opt/airflow/scripts/etl_script.py`
- Veritabanı Şeması: `/docker-entrypoint-initdb.d/init.sql`

## 🔍 Monitoring

- **Logs**: Airflow UI → Graph → Task Logs
- **Database**: PgAdmin → crypto_db → crypto_prices

---
*Data Engineer Portfolio Project*
"""
